// Verifies local manifest/lockfile floor alignment (--offline) and zero drift against npm latest.
import { execFile } from "node:child_process";
import { readFile } from "node:fs/promises";
import { parseArgs, promisify } from "node:util";

const run = promisify(execFile);
const DEP_SECTIONS = ["dependencies", "devDependencies", "optionalDependencies"] as const;
const SEMVER_SPEC_RE = /^(?:\^|~)?(\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?)$/u;

interface PackageManifest {
    readonly dependencies?: Readonly<Record<string, string>>;
    readonly devDependencies?: Readonly<Record<string, string>>;
    readonly optionalDependencies?: Readonly<Record<string, string>>;
}

interface PackageLock {
    readonly packages?: Readonly<Record<string, { readonly version?: string }>>;
}

interface OutdatedEntry {
    readonly current?: string;
    readonly latest?: string;
}

const { values } = parseArgs({
    options: {
        offline: { type: "boolean", default: false },
    },
    strict: true,
});

const manifest = JSON.parse(await readFile("package.json", "utf8")) as PackageManifest;
const lockfile = JSON.parse(await readFile("package-lock.json", "utf8")) as PackageLock;

const localDeps = new Set<string>();
const violations: string[] = [];

for (const section of DEP_SECTIONS) {
    const entries = manifest[section] ?? {};
    for (const [name, spec] of Object.entries(entries)) {
        if (spec.startsWith("file:")) {
            localDeps.add(name);
            continue;
        }
        const match = SEMVER_SPEC_RE.exec(spec.trim());
        if (match === null) {
            violations.push(`package.json ${section}.${name}: unsupported spec '${spec}'`);
            continue;
        }
        const floor = match[1];
        const locked = lockfile.packages?.[`node_modules/${name}`]?.version;
        if (typeof locked !== "string" || locked.length === 0) {
            violations.push(`package-lock.json: missing resolution for ${section}.${name}`);
            continue;
        }
        if (locked !== floor) {
            violations.push(
                `${section}.${name}: manifest floor '${spec}' does not match package-lock.json '${locked}'`,
            );
        }
    }
}

if (violations.length > 0) {
    console.error(`deps:drift FAILED — ${violations.length} local manifest/lockfile mismatch(es):`);
    for (const v of violations) {
        console.error(`  ${v}`);
    }
    process.exit(1);
}

if (values.offline) {
    console.log("deps:check OK (offline)");
    process.exit(0);
}

let outdatedJson = "{}";
try {
    const { stdout } = await run("npm", ["outdated", "--json"], {
        env: { ...process.env, npm_config_fetch_retries: "0", npm_config_fetch_timeout: "15000" },
    });
    outdatedJson = stdout || "{}";
} catch (error) {
    const stdout = (error as { stdout?: unknown })?.stdout;
    if (typeof stdout === "string" && stdout.trim().startsWith("{")) {
        outdatedJson = stdout;
    } else {
        throw error;
    }
}

const outdated = JSON.parse(outdatedJson) as Record<string, OutdatedEntry | OutdatedEntry[]>;
const stale: string[] = [];
for (const [name, rawInfo] of Object.entries(outdated)) {
    if (localDeps.has(name)) {
        continue;
    }
    const info = Array.isArray(rawInfo) ? rawInfo[0] : rawInfo;
    const current = info?.current ?? "missing";
    const latest = info?.latest ?? "unknown";
    if (current !== latest) {
        stale.push(`${name}: ${current} -> ${latest}`);
    }
}

if (stale.length > 0) {
    console.error(`deps:drift FAILED — ${stale.length} package(s) trail npm latest:`);
    for (const s of stale) {
        console.error(`  ${s}`);
    }
    process.exit(1);
}

console.log("deps:drift OK — all dependencies at npm latest");
