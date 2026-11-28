// {§plurnkbot-telegram-bridge}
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

export function markdownToTelegramHtml(markdown: string): string {
    const normalized = markdown.replace(/\r\n?/gu, "\n");
    const tokens: string[] = [];
    const stash = (html: string): string => {
        const idx = tokens.length;
        tokens.push(html);
        return `\u0000TGHTML${idx}\u0000`;
    };

    // 1. Protect fenced code blocks first so inner markdown and HTML stay untouched.
    let work = normalized.replace(
        /```([A-Za-z0-9_+#.-]*)[ \t]*\n([\s\S]*?)```/gu,
        (_match, rawLang: string, code: string) => {
            const trimmedCode = code.replace(/\n$/u, "");
            const escaped = escapeTelegramHtml(trimmedCode);
            const lang = rawLang.trim();
            if (lang.length > 0 && SAFE_CODE_LANG.test(lang)) {
                return stash(`<pre><code class="language-${escapeHtmlAttr(lang)}">${escaped}</code></pre>`);
            }
            return stash(`<pre>${escaped}</pre>`);
        },
    );

    // 2. Protect inline code spans before escaping and inline formatting.
    work = work.replace(/`([^`\n]+)`/gu, (_match, code: string) =>
        stash(`<code>${escapeTelegramHtml(code)}</code>`),
    );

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
