// Verifies hermetic manifest range grammar, watched ledger, lockfile, and allowScripts policy (--offline),
// plus live npm registry freshness and watched verification age budget.
import { readFile } from "node:fs/promises";
import { parseArgs } from "node:util";

const DEP_SECTIONS = ["dependencies", "devDependencies", "optionalDependencies"] as const;
const SEMVER_RE = /^\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?$/u;
const CARET_SEMVER_RE = /^\^\d+\.\d+\.\d+$/u;
const DATE_RE = /^\d{4}-\d{2}-\d{2}$/u;
const DAY_MS = 86_400_000;
const UNREACHABLE_RE =
    /network timeout|ETIMEDOUT|ECONNRESET|ENOTFOUND|EAI_AGAIN|ERR_SOCKET_TIMEOUT|FETCH_ERROR|fetch failed|socket hang up|timed out/iu;

interface WaiverEntry {
    readonly reason?: unknown;
    readonly issue?: unknown;
    readonly lane?: unknown;
}

interface WatchedEntry {
    readonly name?: unknown;
    readonly requirement?: unknown;
    readonly resolved?: unknown;
    readonly verifiedLatest?: unknown;
    readonly verifiedAt?: unknown;
    readonly budgetDays?: unknown;
    readonly why?: unknown;
}

interface DepsPolicy {
    readonly waivers?: Readonly<Record<string, WaiverEntry>>;
    readonly ownerVeto?: readonly string[];
    readonly watchedFamilies?: readonly string[];
    readonly watched?: readonly WatchedEntry[];
}

interface PackageManifest {
    readonly dependencies?: Readonly<Record<string, string>>;
    readonly devDependencies?: Readonly<Record<string, string>>;
    readonly optionalDependencies?: Readonly<Record<string, string>>;
    readonly peerDependencies?: Readonly<Record<string, string>>;
    readonly allowScripts?: Readonly<Record<string, boolean>>;
}

interface PackageLock {
    readonly packages?: Readonly<
        Record<string, { readonly version?: string; readonly hasInstallScript?: boolean }>
    >;
}

function hasValidWaiver(
    waivers: Readonly<Record<string, WaiverEntry>>,
    ownerVeto: ReadonlySet<string>,
    name: string,
): boolean {
    if (ownerVeto.has(name)) return false;
    const w = waivers[name];
    return Boolean(
        w &&
            typeof w === "object" &&
            typeof w.reason === "string" &&
            w.reason.trim().length > 0 &&
            typeof w.issue === "string" &&
            /^https?:\/\/.+\/issues\/\d+$/u.test(w.issue) &&
            typeof w.lane === "string" &&
            w.lane.trim().length > 0,
    );
}

const { values } = parseArgs({
    options: {
        offline: { type: "boolean", default: false },
    },
    strict: true,
});

const [policyRaw, manifestRaw, lockfileRaw] = await Promise.all([
    readFile("deps-waivers.json", "utf8"),
    readFile("package.json", "utf8"),
    readFile("package-lock.json", "utf8"),
]);

const policy = JSON.parse(policyRaw) as DepsPolicy;
const manifest = JSON.parse(manifestRaw) as PackageManifest;
const lockfile = JSON.parse(lockfileRaw) as PackageLock;

const watched = Array.isArray(policy.watched) ? policy.watched : [];
const watchedFamilies = Array.isArray(policy.watchedFamilies) ? policy.watchedFamilies : [];
const ownerVeto = new Set(Array.isArray(policy.ownerVeto) ? policy.ownerVeto : []);
const waivers: Readonly<Record<string, WaiverEntry>> =
    policy.waivers && typeof policy.waivers === "object" && !Array.isArray(policy.waivers)
        ? policy.waivers
        : {};

const violations: string[] = [];

if (watched.length === 0) {
    violations.push("deps-waivers.json: watched list must not be empty");
}

for (const name of Object.keys(waivers)) {
    if (ownerVeto.has(name)) {
        violations.push(`deps-waivers.json: ${name} is listed in ownerVeto and cannot be waived`);
    }
    if (!hasValidWaiver(waivers, new Set(), name)) {
        violations.push(
            `deps-waivers.json: waiver for ${name} requires { reason, issue (canonical URL), lane }`,
        );
    }
}

const allDeps = new Map<string, { readonly section: string; readonly spec: string }>();
const localDeps = new Set<string>();
for (const section of DEP_SECTIONS) {
    for (const [name, spec] of Object.entries(manifest[section] ?? {})) {
        if (spec.startsWith("file:")) {
            localDeps.add(name);
            continue;
        }
        allDeps.set(name, { section, spec });
    }
}

const watchedNames = new Set<string>();
for (const entry of watched) {
    const { name, requirement, resolved, verifiedLatest, verifiedAt, budgetDays, why } = entry;
    if (typeof name !== "string" || name.length === 0) {
        violations.push("deps-waivers.json: watched entry is missing a package name");
        continue;
    }
    watchedNames.add(name);
    if (!ownerVeto.has(name) && !Object.hasOwn(waivers, name)) {
        violations.push(
            `deps-waivers.json: unwaived watched dependency ${name} must be listed in ownerVeto`,
        );
    }
    if (typeof why !== "string" || why.trim().length === 0) {
        violations.push(`deps-waivers.json: ${name} is missing a non-empty 'why' rationale`);
    }
    if (!SEMVER_RE.test(String(resolved))) {
        violations.push(`deps-waivers.json: ${name}.resolved '${String(resolved)}' is not an exact semver`);
    }
    if (!SEMVER_RE.test(String(verifiedLatest))) {
        violations.push(
            `deps-waivers.json: ${name}.verifiedLatest '${String(verifiedLatest)}' is not an exact semver`,
        );
    }
    if (resolved !== verifiedLatest) {
        violations.push(
            `deps-waivers.json: ${name}.resolved (${String(resolved)}) does not match verifiedLatest (${String(verifiedLatest)})`,
        );
    }
    if (
        !DATE_RE.test(String(verifiedAt)) ||
        Number.isNaN(Date.parse(`${String(verifiedAt)}T00:00:00Z`))
    ) {
        violations.push(`deps-waivers.json: ${name}.verifiedAt '${String(verifiedAt)}' must be YYYY-MM-DD`);
    }
    if (!Number.isSafeInteger(budgetDays) || (budgetDays as number) <= 0 || (budgetDays as number) > 30) {
        violations.push(`deps-waivers.json: ${name}.budgetDays must be an integer in 1..30`);
    }

    const dep = allDeps.get(name);
    if (dep === undefined) {
        violations.push(
            `package.json: watched dependency ${name} is not declared in dependencies/devDependencies/optionalDependencies`,
        );
        continue;
    }
    if (requirement === "exact") {
        if (dep.spec !== resolved) {
            violations.push(
                `package.json: ${name} requires exact pin '${String(resolved)}', found '${dep.spec}'`,
            );
        }
    } else if (requirement === "caret") {
        const expected = `^${String(resolved)}`;
        if (dep.spec !== expected) {
            violations.push(
                `package.json: ${name} requires caret range '${expected}', found '${dep.spec}'`,
            );
        }
    } else {
        violations.push(
            `deps-waivers.json: ${name}.requirement '${String(requirement)}' must be 'exact' or 'caret'`,
        );
    }

    const lockEntry = lockfile.packages?.[`node_modules/${name}`];
    if (!lockEntry || typeof lockEntry.version !== "string") {
        violations.push(`package-lock.json: missing node_modules/${name} resolution`);
    } else if (lockEntry.version !== resolved) {
        violations.push(
            `package-lock.json: node_modules/${name} resolves to '${lockEntry.version}', expected '${String(resolved)}' from deps-waivers.json`,
        );
    }
}

for (const [name, { section, spec }] of allDeps) {
    if (watchedFamilies.some((prefix) => name.startsWith(prefix)) && !watchedNames.has(name)) {
        violations.push(
            `package.json: ${name} belongs to a watched family (${watchedFamilies.join(", ")}) and must be listed in deps-waivers.json`,
        );
    }
    if (
        !watchedNames.has(name) &&
        !CARET_SEMVER_RE.test(spec) &&
        !hasValidWaiver(waivers, ownerVeto, name)
    ) {
        violations.push(
            `package.json: ${section}.${name} requires caret range '^x.y.z' (found '${spec}') unless watched or waived in deps-waivers.json`,
        );
    }
    const floor = spec.replace(/^\^/u, "");
    const lockEntry = lockfile.packages?.[`node_modules/${name}`];
    if (!lockEntry || typeof lockEntry.version !== "string" || lockEntry.version.length === 0) {
        violations.push(`package-lock.json: missing resolution for package.json ${section}.${name}`);
    } else if (lockEntry.version !== floor) {
        violations.push(
            `${section}.${name}: manifest floor '${spec}' does not match package-lock.json '${lockEntry.version}'`,
        );
    }
}

for (const [name, spec] of Object.entries(manifest.peerDependencies ?? {})) {
    if (!CARET_SEMVER_RE.test(spec)) {
        violations.push(
            `package.json: peerDependencies.${name} requires single-major caret range '^x.y.z', found '${spec}'`,
        );
    }
}

const allowScripts = manifest.allowScripts ?? {};
for (const [pkgPath, info] of Object.entries(lockfile.packages ?? {})) {
    if (!pkgPath.startsWith("node_modules/") || !info?.hasInstallScript) continue;
    const pkgName = pkgPath.replace(/^.*node_modules\//u, "");
    const key = `${pkgName}@${String(info.version)}`;
    if (!Object.hasOwn(allowScripts, key)) {
        violations.push(`package.json: allowScripts does not review install script for ${key}`);
    }
}

if (violations.length > 0) {
    console.error(`deps:check FAILED — ${violations.length} local policy violation(s):`);
    for (const v of violations) {
        console.error(`  ${v}`);
    }
    process.exit(1);
}

if (values.offline) {
    console.log("deps:check OK (range grammar, watched ledger, lockfile, and allowScripts aligned)");
    process.exit(0);
}

const nowMs = Date.now();
const ageViolations: string[] = [];
for (const entry of watched) {
    const verifiedMs = Date.parse(`${String(entry.verifiedAt)}T00:00:00Z`);
    const elapsedDays = Math.floor((nowMs - verifiedMs) / DAY_MS);
    if (elapsedDays > (entry.budgetDays as number)) {
        ageViolations.push(
            `${String(entry.name)}: verifiedAt ${String(entry.verifiedAt)} is ${elapsedDays}d old (budget: ${String(entry.budgetDays)}d)`,
        );
    }
}
if (ageViolations.length > 0) {
    console.error(`deps:drift FAILED — ${ageViolations.length} watched verification age violation(s):`);
    for (const v of ageViolations) {
        console.error(`  ${v}`);
    }
    process.exit(1);
}

const entries = [...allDeps.entries()].map(([name, { section, spec }]) => ({
    section,
    name,
    spec,
}));

let results: Array<{
    readonly section: string;
    readonly name: string;
    readonly spec: string;
    readonly latest: string;
}>;
try {
    results = await Promise.all(
        entries.map(async ({ section, name, spec }) => {
            const encoded = encodeURIComponent(name).replace("%40", "@");
            const response = await fetch(`https://registry.npmjs.org/${encoded}/latest`);
            if (!response.ok) {
                throw new Error(`registry ${response.status} for ${name}`);
            }
            const body = (await response.json()) as { readonly version?: unknown };
            return { section, name, spec, latest: String(body.version ?? "unknown") };
        }),
    );
} catch (cause) {
    const message =
        cause instanceof Error ? `${cause.message}\n${String(cause.cause ?? "")}` : String(cause);
    if (!UNREACHABLE_RE.test(message)) throw cause;
    console.warn(
        `deps:drift: registry unreachable — continuing offline.\n${message.trim().slice(0, 240)}`,
    );
    process.exit(0);
}

const blockers: string[] = [];
let waivedCount = 0;
for (const { section, name, spec, latest } of results) {
    if (localDeps.has(name)) continue;
    const floor = spec.replace(/^\^/u, "");
    const locked = lockfile.packages?.[`node_modules/${name}`]?.version;
    if (floor === latest && locked === latest) continue;
    if (hasValidWaiver(waivers, ownerVeto, name)) {
        waivedCount += 1;
        const w = waivers[name];
        console.log(
            `waived  ${name} ${locked ?? floor} → ${latest}  ${String(w.issue)} (${String(w.lane)})`,
        );
        continue;
    }
    blockers.push(
        `${section}.${name}: spec=${spec} locked=${locked ?? "missing"} latest=${latest}` +
            `${ownerVeto.has(name) ? " [ownerVeto — waiver forbidden]" : ""}`,
    );
}

if (blockers.length > 0) {
    console.error(`deps:drift FAILED — ${blockers.length} outdated & unwaived:`);
    for (const line of blockers) {
        console.error(`  ${line}`);
    }
    process.exit(1);
}

console.log(`deps:drift OK — ${entries.length} checked, ${waivedCount} waived, 0 blocking`);
