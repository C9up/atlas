/**
 * Atlas's two Rust engines in an `@c9up/orbit` app: its native modules
 * `AtlasQuery`, the same query compiler, and `AtlasDb`, a SQLite driver that
 * answers as the Node one does. engines.ts's counterpart.
 */

import { hasNativeModule, nativeModule } from "@c9up/orbit/modules";
import type { NapiModule, NativeBinding } from "./engines.js";
import {
	E_ATLAS_CONNECTION_FAILED,
	E_ATLAS_DB_DRIVER_NOT_FOUND,
	E_ATLAS_LISTEN_UNSUPPORTED,
	E_ATLAS_NAPI_NOT_FOUND,
} from "./errors.js";

/** A handle is a database or one transaction in it. */
interface AtlasDb {
	connect(url: string, pragmas: string[][]): Promise<number>;
	query(handle: number, sql: string, paramsJson: string): Promise<string>;
	execute(handle: number, sql: string, paramsJson: string): Promise<string>;
	batch(handle: number, batchJson: string): Promise<number>;
	begin(handle: number, isolationLevel: string | null): Promise<number>;
	commit(handle: number): Promise<void>;
	rollback(handle: number): Promise<void>;
	close(handle: number): Promise<void>;
	lock(name: string): Promise<number>;
	unlock(lock: number): Promise<void>;
}

const missing = (name: string): string =>
	`the app has no ${name} native module: build it with a version of @c9up/orbit that has one`;

export function loadCompiler(): NativeBinding {
	if (!hasNativeModule("AtlasQuery")) {
		throw new E_ATLAS_NAPI_NOT_FOUND([missing("AtlasQuery")]);
	}
	return nativeModule<NativeBinding>("AtlasQuery");
}

function atlasDb(): AtlasDb {
	if (!hasNativeModule("AtlasDb")) {
		throw new E_ATLAS_DB_DRIVER_NOT_FOUND([
			`Database driver not available: ${missing("AtlasDb")}`,
		]);
	}
	return nativeModule<AtlasDb>("AtlasDb");
}

const statements = (db: AtlasDb, handle: number) => ({
	query: (sql: string, paramsJson: string) => db.query(handle, sql, paramsJson),
	execute: (sql: string, paramsJson: string) =>
		db.execute(handle, sql, paramsJson),
});

/** How long a transaction waits for its turn: sqlx's own limit, on Node. */
const PATIENCE_MS = 30_000;

/**
 * SQLite has one writer at a time, and the driver one connection for them:
 * each transaction asks for its turn, and gets the function that ends it.
 */
export function oneAtATime(): () => Promise<() => void> {
	let busy = false;
	const waiting: Array<() => void> = [];
	const end = (): void => {
		const next = waiting.shift();
		if (next === undefined) busy = false;
		else next();
	};
	/** Ending twice (a rollback after a refused commit) ends one turn. */
	const turn = (): (() => void) => {
		let ended = false;
		return () => {
			if (!ended) end();
			ended = true;
		};
	};
	return () => {
		if (!busy) {
			busy = true;
			return Promise.resolve(turn());
		}
		return new Promise((resolve, reject) => {
			const start = (): void => {
				clearTimeout(timer);
				resolve(turn());
			};
			const timer = setTimeout(() => {
				waiting.splice(waiting.indexOf(start), 1);
				reject(
					new E_ATLAS_CONNECTION_FAILED([
						"a transaction waited 30 s for another to end: inside one, use its client alone",
					]),
				);
			}, PATIENCE_MS);
			waiting.push(start);
		});
	};
}

export function loadNativeDb(): NapiModule {
	const db = atlasDb();
	return {
		ReamDatabase: {
			async connect(url, _poolMin, _poolMax, pragmas) {
				const handle = await db.connect(url, pragmas ?? []);
				const run = statements(db, handle);
				const turn = oneAtATime();
				return {
					...run,
					// SQLite has no statement timeout; the Node driver ignores it too.
					queryTimed: run.query,
					executeTimed: run.execute,
					runInTransaction: (batchJson) => db.batch(handle, batchJson),
					async begin(isolationLevel) {
						const end = await turn();
						let trx: number;
						try {
							trx = await db.begin(handle, isolationLevel ?? null);
						} catch (error) {
							end();
							throw error;
						}
						return {
							...statements(db, trx),
							commit: () => db.commit(trx).finally(end),
							rollback: () => db.rollback(trx).finally(end),
						};
					},
					async ping() {
						await run.query("SELECT 1", "[]");
					},
					poolSize: () => 1,
					async listener() {
						throw new E_ATLAS_LISTEN_UNSUPPORTED([
							"LISTEN is PostgreSQL's: SQLite has none.",
						]);
					},
					close: () => db.close(handle),
				};
			},
		},
	};
}

/**
 * Run `work` while no other instance of the app runs its own on `name`. The
 * system ends the lock with the process: a crash leaves none behind.
 */
export async function exclusively<T>(
	name: string,
	work: () => Promise<T>,
): Promise<T> {
	const db = atlasDb();
	const lock = await db.lock(name);
	try {
		return await work();
	} finally {
		await db.unlock(lock);
	}
}
