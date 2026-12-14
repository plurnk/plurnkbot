// {§plurnkbot-chat-bridge}
// Safe Markdown -> Telegram HTML subset renderer (<b>, <i>, <s>, <code>, <pre>, <a>, <blockquote>)
// preserving code blocks, inline code, and identifier underscores (e.g. matt_parrott) verbatim.

const SAFE_CODE_LANG = /^[A-Za-z0-9_+#.-]{1,32}$/u;

export function escapeTelegramHtml(text: string): string {
    return text.replace(/&/gu, "&amp;").replace(/</gu, "&lt;").replace(/>/gu, "&gt;");
}

function escapeHtmlAttr(value: string): string {
    return escapeTelegramHtml(value).replace(/"/gu, "&quot;");
}

function isSafeHttpUrl(raw: string): boolean {
    try {
        const parsed = new URL(raw);
        return parsed.protocol === "http:" || parsed.protocol === "https:";
    } catch {
        return false;
    }
}

export interface UnclosedCodeFence {
    readonly fence: string;
    readonly lang: string;
}

export function findUnclosedCodeFence(markdown: string): UnclosedCodeFence | null {
    const normalized = markdown.replace(/\r\n?/gu, "\n");
    let pos = 0;
    while (pos < normalized.length) {
        const openRe = /(?<!`)(`{3,})([A-Za-z0-9_+#.-]*)[ \t]*\n/gu;
        openRe.lastIndex = pos;
        const openMatch = openRe.exec(normalized);
        if (openMatch === null) {
            return null;
        }
        const fence = openMatch[1]!;
        const rawLang = openMatch[2]!.trim();
        const lang = rawLang.length > 0 && SAFE_CODE_LANG.test(rawLang) ? rawLang : "";
        const afterOpen = openMatch.index + openMatch[0].length;
        const closeRe = new RegExp(`(?<!\`)\`{${fence.length},}`, "gu");
        closeRe.lastIndex = afterOpen;
        const closeMatch = closeRe.exec(normalized);
        if (closeMatch === null) {
            return { fence, lang };
        }
        pos = closeMatch.index + closeMatch[0].length;
    }
    return null;
}

export function markdownToTelegramHtml(markdown: string): string {
    const normalized = markdown.replace(/\r\n?/gu, "\n");
    const tokens: string[] = [];
    const stash = (html: string): string => {
        const idx = tokens.length;
        tokens.push(html);
        return `\u0000TGHTML${idx}\u0000`;
    };

    // 1. Protect fenced code blocks (3+ CommonMark backtick runs) first so inner markdown, backticks, and HTML stay untouched.
    let work = normalized.replace(
        /(?<!`)(`{3,})([A-Za-z0-9_+#.-]*)[ \t]*\n([\s\S]*?)(?<!`)\1`*/gu,
        (_match, _fence: string, rawLang: string, code: string) => {
            const trimmedCode = code.replace(/\n$/u, "");
            const escaped = escapeTelegramHtml(trimmedCode);
            const lang = rawLang.trim();
            if (lang.length > 0 && SAFE_CODE_LANG.test(lang)) {
                return stash(`<pre><code class="language-${escapeHtmlAttr(lang)}">${escaped}</code></pre>`);
            }
            return stash(`<pre>${escaped}</pre>`);
        },
    );

    // 2. Protect inline code spans (single or multi-backtick CommonMark spans) before escaping and inline formatting.
    work = work.replace(/(?<!`)(`+)(?!`)([^\n]+?)(?<!`)\1(?!`)/gu, (_match, ticks: string, rawCode: string) => {
        const code =
            ticks.length > 1 &&
            rawCode.length >= 2 &&
            rawCode.startsWith(" ") &&
            rawCode.endsWith(" ") &&
            rawCode.trim().length > 0
                ? rawCode.slice(1, -1)
                : rawCode;
        return stash(`<code>${escapeTelegramHtml(code)}</code>`);
    });

    // 3. Escape all remaining raw HTML characters.
    work = escapeTelegramHtml(work);

    // 4. Convert safe [label](https://...) links before bold/italic so underscores in URLs stay intact.
    work = work.replace(
        /\[([^\]\n]+)\]\((https?:\/\/[^\s)]+)\)/gu,
        (fullMatch, label: string, rawUrl: string) => {
            const unescapedUrl = rawUrl.replace(/&amp;/gu, "&");
            if (!isSafeHttpUrl(unescapedUrl)) {
                return fullMatch;
            }
            return stash(`<a href="${escapeHtmlAttr(unescapedUrl)}">${label}</a>`);
        },
    );

    // 5. Block-level lines: ATX headings and grouped blockquotes.
    const lines = work.split("\n");
    const renderedLines: string[] = [];
    let quoteBuffer: string[] = [];

    const flushQuotes = (): void => {
        if (quoteBuffer.length === 0) return;
        renderedLines.push(`<blockquote>${quoteBuffer.join("\n")}</blockquote>`);
        quoteBuffer = [];
    };

    for (const line of lines) {
        const quoteMatch = /^&gt; ?(.*)$/u.exec(line);
        if (quoteMatch !== null) {
            quoteBuffer.push(quoteMatch[1]);
            continue;
        }
        flushQuotes();
        const headingMatch = /^#{1,6}\s+(.+?)\s*#*$/u.exec(line);
        if (headingMatch !== null) {
            renderedLines.push(`<b>${headingMatch[1]}</b>`);
            continue;
        }
        renderedLines.push(line);
    }
    flushQuotes();
    work = renderedLines.join("\n");

    // 6. Inline emphasis (word-boundary guarded for '_' so snake_case handles never italicize).
    work = work.replace(/\*\*([^*\n]+?)\*\*/gu, "<b>$1</b>");
    work = work.replace(/(?<![A-Za-z0-9_])__([^_\n]+?)__(?![A-Za-z0-9_])/gu, "<b>$1</b>");
    work = work.replace(/~~([^~\n]+?)~~/gu, "<s>$1</s>");
    work = work.replace(/(?<!\*)\*([^*\n]+?)\*(?!\*)/gu, "<i>$1</i>");
    work = work.replace(/(?<![A-Za-z0-9_])_([^_\n]+?)_(?![A-Za-z0-9_])/gu, "<i>$1</i>");

    // 7. Restore stashed HTML tokens (outermost to innermost: links, inline code, fenced code).
    for (let i = tokens.length - 1; i >= 0; i -= 1) {
        work = work.replaceAll(`\u0000TGHTML${i}\u0000`, tokens[i]);
    }
    return work;
}

export interface FittedTelegramHtml {
    readonly markdown: string;
    readonly html: string;
    readonly truncated: boolean;
}

function isHighSurrogateCodeUnit(code: number): boolean {
    return code >= 0xd800 && code <= 0xdbff;
}

function finalizeTruncatedMarkdown(prefix: string): string {
    let trimmed = prefix.replace(/\s+$/u, "");
    const unclosed = findUnclosedCodeFence(trimmed);
    if (unclosed !== null) {
        // Drop a trailing incomplete fence line opener if present, then close the open fence cleanly.
        trimmed = `${trimmed.replace(/\n?`+$/u, "")}\n${unclosed.fence}`;
        return `${trimmed}\n\n…`;
    }
    const closedFenceRe = /(?<!`)(`{3,})([A-Za-z0-9_+#.-]*)[ \t]*\n[\s\S]*?(?<!`)\1`*/gu;
    let lastFenceEnd = -1;
    for (const match of trimmed.matchAll(closedFenceRe)) {
        lastFenceEnd = (match.index ?? 0) + match[0].length;
    }
    const tail = lastFenceEnd >= 0 ? trimmed.slice(lastFenceEnd) : trimmed;
    const lastNewline = tail.lastIndexOf("\n");
    const lastLine = lastNewline >= 0 ? tail.slice(lastNewline + 1) : tail;
    const strippedSpans = lastLine.replace(/(?<!`)(`+)(?!`)([^\n]+?)(?<!`)\1(?!`)/gu, "");
    if (strippedSpans.includes("`")) {
        const lineStart = trimmed.length - lastLine.length;
        const openIdxInLine = lastLine.lastIndexOf("`");
        let runStart = lineStart + openIdxInLine;
        while (runStart > lineStart && trimmed.charCodeAt(runStart - 1) === 0x60) {
            runStart -= 1;
        }
        trimmed = trimmed.slice(0, runStart).replace(/\s+$/u, "");
    }
    return trimmed.length > 0 ? `${trimmed}\n\n…` : "…";
}

/**
 * Fits Markdown into Telegram's rendered HTML character limit (4,096 chars) without ever
 * severing an HTML tag, entity, surrogate pair, or fenced code block.
 */
export function fitMarkdownForTelegramHtml(
    markdown: string,
    maxHtmlLength: number,
): FittedTelegramHtml {
    const normalized = markdown.replace(/\r\n?/gu, "\n");
    const fullHtml = markdownToTelegramHtml(normalized);
    if (fullHtml.length <= maxHtmlLength) {
        return { markdown: normalized, html: fullHtml, truncated: false };
    }
    if (maxHtmlLength <= 1) {
        const tiny = maxHtmlLength === 1 ? "…" : "";
        return { markdown: tiny, html: tiny, truncated: true };
    }

    let lo = 0;
    let hi = normalized.length;
    let best = 0;
    while (lo <= hi) {
        const mid = Math.floor((lo + hi) / 2);
        const safeMid =
            mid > 0 && mid < normalized.length && isHighSurrogateCodeUnit(normalized.charCodeAt(mid - 1))
                ? mid - 1
                : mid;
        const candidateMd = finalizeTruncatedMarkdown(normalized.slice(0, safeMid));
        const candidateHtml = markdownToTelegramHtml(candidateMd);
        if (candidateHtml.length <= maxHtmlLength) {
            best = safeMid;
            lo = mid + 1;
        } else {
            hi = mid - 1;
        }
    }

    // Prefer breaking on a newline or space near the cut so words aren't chopped mid-token.
    let cut = best;
    if (cut > 120) {
        const windowStart = Math.max(0, cut - 80);
        const slice = normalized.slice(windowStart, cut);
        const lastNl = slice.lastIndexOf("\n");
        const lastWs = slice.lastIndexOf(" ");
        const snap = lastNl >= 0 ? windowStart + lastNl : lastWs >= 0 ? windowStart + lastWs : -1;
        if (snap > 0) {
            const snappedMd = finalizeTruncatedMarkdown(normalized.slice(0, snap));
            if (markdownToTelegramHtml(snappedMd).length <= maxHtmlLength) {
                cut = snap;
            }
        }
    }

    const finalMd = finalizeTruncatedMarkdown(normalized.slice(0, cut));
    const finalHtml = markdownToTelegramHtml(finalMd);
    if (finalHtml.length <= maxHtmlLength) {
        return { markdown: finalMd, html: finalHtml, truncated: true };
    }
    const fallback = "…";
    return { markdown: fallback, html: fallback, truncated: true };
}
