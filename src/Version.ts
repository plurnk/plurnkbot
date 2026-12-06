// {§plurnkbot-runner}
// Single source of truth for the runtime package version read from package.json.
import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import { fileURLToPath } from "node:url";

export const PACKAGE_ROOT = resolve(fileURLToPath(new URL("..", import.meta.url)));

function loadPackageVersion(): string {
    try {
        const pkg = JSON.parse(readFileSync(resolve(PACKAGE_ROOT, "package.json"), "utf8")) as {
            readonly version?: unknown;
        };
        return typeof pkg.version === "string" && pkg.version.trim().length > 0
            ? pkg.version.trim()
            : "0.0.0";
    } catch {
        return "0.0.0";
    }
}

export const PACKAGE_VERSION: string = loadPackageVersion();
