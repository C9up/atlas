/**
 * What the migration runner asks of Node: the migration files, a schema dump,
 * and who holds the lock. An `@c9up/orbit` app takes migrationHost.rn.ts in its
 * place: `#migration-host` in package.json.
 */

import { randomUUID } from "node:crypto";
import { readFileSync, readlinkSync } from "node:fs";
import * as fsp from "node:fs/promises";
import { hostname } from "node:os";
import * as path from "node:path";
import { pathToFileURL } from "node:url";
import type { Exception } from "@c9up/flare";
import {
	E_ATLAS_MIGRATION_DUPLICATE,
	E_ATLAS_MIGRATION_INVALID,
	E_MISSING_SCHEMA_FILES,
} from "../errors.js";
import { assertPathInsideBase, pathExists } from "../utils/safePath.js";
import {
	isScriptFile,
	SCRIPT_EXTENSIONS,
	scriptName,
} from "../utils/scriptFile.js";
import { readLockToken } from "./lockToken.js";
import type { MigrationClass } from "./Migration.js";

export { pathExists } from "../utils/safePath.js";
export { readSchemaDumpManifest } from "./SchemaDumper.js";

export function readTextFile(file: string): Promise<string> {
	return fsp.readFile(file, "utf8");
}

/**
 * The running kernel and pid namespace this process lives in, or `undefined`
 * where they cannot be read (not Linux, `/proc` hidden).
 *
 * A pid only means something to a process that shares its kernel and its pid
 * namespace, and a hostname proves neither: cloned VMs, a fixed compose
 * `hostname:`, `hostNetwork` pods and every default `localhost` share one. The
 * boot id is random per boot of a kernel, so it names the machine (containers
 * share their host's); the namespace inode then tells two containers on that
 * kernel apart. Read once: neither changes while the process runs.
 */
let processIdentityCache: string | null | undefined;
function processIdentity(): string | undefined {
	if (processIdentityCache === undefined) {
		processIdentityCache = null;
		try {
			const boot = readFileSync(
				"/proc/sys/kernel/random/boot_id",
				"utf8",
			).trim();
			const namespace = /^pid:\[(\d+)\]$/.exec(
				readlinkSync("/proc/self/ns/pid"),
			);
			if (/^[0-9a-f-]{36}$/.test(boot) && namespace?.[1] !== undefined) {
				processIdentityCache = `${boot}:${namespace[1]}`;
			}
		} catch {
			// No identity: a lock this process takes is never reclaimed by anyone.
		}
	}
	return processIdentityCache ?? undefined;
}

/**
 * Who holds the migration lock, in a form a later run can act on.
 *
 * The token has to be unique — reading it back is what tells a writer it won
 * the conditional UPDATE — but a bare UUID says nothing about the holder, so a
 * lock abandoned by a killed process looked exactly like one a live migration
 * is using. Carrying the pid, the host and the process identity (kernel boot +
 * pid namespace) makes the difference checkable:
 * `<pid>@<host>/<boot id>:<pid ns inode>/<uuid>`, or `<pid>@<host>/<uuid>` where
 * the identity cannot be read, which no run ever reclaims.
 */
export function mintLockToken(): string {
	const identity = processIdentity();
	const scope = identity === undefined ? "" : `${identity}/`;
	return `${process.pid}@${hostname()}/${scope}${randomUUID()}`;
}

/** The `code` of a Node system error, without asserting the error's shape. */
function errnoCode(error: unknown): string | undefined {
	if (typeof error !== "object" || error === null) return undefined;
	const code = Reflect.get(error, "code");
	return typeof code === "string" ? code : undefined;
}

/**
 * Is the process that took this lock gone?
 *
 * Only answerable for a lock taken by a process on THIS kernel, in THIS pid
 * namespace: a pid means nothing anywhere else, and a matching hostname does
 * not prove the holder is here — guessing is how two migrations end up running
 * at once. A token without that identity (minted where it could not be read,
 * or by an older atlas) is never reclaimed; `migration:unlock` clears it.
 * Signal 0 sends nothing — it only asks whether the process is still there —
 * and `EPERM` means it is, owned by another user. Anything short of a definite
 * "no such process" leaves the lock alone.
 *
 * A recycled pid can only make this answer "still running", which is the
 * behaviour there was before.
 */
export function holderIsGone(token: string): boolean {
	const held = readLockToken(token);
	const identity = processIdentity();
	if (
		held === undefined ||
		identity === undefined ||
		held.identity !== identity ||
		held.host !== hostname()
	) {
		return false;
	}
	try {
		process.kill(held.pid, 0);
		return false;
	} catch (error) {
		return errnoCode(error) === "ESRCH";
	}
}

/**
 * Discover migration names (file names without extension) in `dir`, sorted by
 * `order`. Two files with one name (`x.ts` beside its compiled `x.js`) are
 * refused: both used to be discovered and the migration ran twice in one batch.
 */
export async function discoverMigrations(
	dir: string,
	order: ((a: string, b: string) => number) | undefined,
): Promise<string[]> {
	let entries: string[];
	try {
		entries = await fsp.readdir(dir);
	} catch (err) {
		// Missing directory → no migrations. Any other error propagates.
		if (errnoCode(err) === "ENOENT") return [];
		throw err;
	}
	const files = entries.filter(isScriptFile).sort(order);
	const seen = new Map<string, string>();
	for (const file of files) {
		const name = scriptName(file);
		const other = seen.get(name);
		if (other !== undefined) throw duplicateMigration(name, other, file);
		seen.set(name, file);
	}
	return [...seen.keys()];
}

/** The one script file holding the migration `name`. */
async function migrationFile(dir: string, name: string): Promise<string> {
	const found: string[] = [];
	for (const ext of SCRIPT_EXTENSIONS) {
		const candidate = path.join(dir, `${name}${ext}`);
		if (await pathExists(candidate)) found.push(candidate);
	}
	const [file, other] = found;
	if (file === undefined) {
		throw new E_MISSING_SCHEMA_FILES([name]);
	}
	if (other !== undefined) {
		throw duplicateMigration(name, path.basename(file), path.basename(other));
	}
	return file;
}

/** The default export of the migration `name`'s file in `dir`. */
export async function loadMigrationClass(
	dir: string,
	name: string,
): Promise<MigrationClass> {
	await assertPathInsideBase(dir, `${name}.ts`, invalidMigration, "Migration");

	const filePath = await migrationFile(dir, name);

	// ESM dynamic import on Windows REQUIRES a file:// URL — a bare
	// `C:\…` path triggers ERR_UNSUPPORTED_ESM_URL_SCHEME. `pathToFileURL`
	// normalizes both Windows and POSIX paths to a valid URL.
	const mod = await import(pathToFileURL(path.resolve(filePath)).href);
	const Loaded = mod.default;

	if (!Loaded || typeof Loaded !== "function") {
		throw new E_ATLAS_MIGRATION_INVALID([
			`Migration ${name} must export a default class`,
		]);
	}
	return Loaded;
}

function invalidMigration(message: string): Exception {
	return new E_ATLAS_MIGRATION_INVALID([message]);
}

function duplicateMigration(
	name: string,
	first: string,
	second: string,
): E_ATLAS_MIGRATION_DUPLICATE {
	return new E_ATLAS_MIGRATION_DUPLICATE(
		`Two files hold the migration '${name}': ${first} and ${second}.`,
	);
}
