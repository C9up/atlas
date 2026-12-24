/**
 * migrationHost.ts in an `@c9up/orbit` app, which has no migration files: the
 * runner is given its migrations (`new MigrationRunner(db, { migrations })`).
 */

import { randomUUID } from "#platform";
import { E_UNSUPPORTED } from "../errors.js";
import type { MigrationClass } from "./Migration.js";

function noFiles(): Promise<never> {
	return Promise.reject(
		new E_UNSUPPORTED([
			"An orbit app has no migration files and no schema dumps: give the runner `migrations`.",
		]),
	);
}

export const pathExists: (path: string) => Promise<boolean> = noFiles;
export const readTextFile: (file: string) => Promise<string> = noFiles;
export const readSchemaDumpManifest: (dumpPath: string) => Promise<undefined> =
	noFiles;
export const discoverMigrations: (
	dir: string,
	order: ((a: string, b: string) => number) | undefined,
) => Promise<string[]> = noFiles;
export const loadMigrationClass: (
	dir: string,
	name: string,
) => Promise<MigrationClass> = noFiles;

/** It says nothing of who holds it: `openDatabase` has a lock that ends with the app. */
export function mintLockToken(): string {
	return `orbit/${randomUUID()}`;
}

export function holderIsGone(_token: string): boolean {
	return false;
}
