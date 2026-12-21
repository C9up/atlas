/**
 * NapiDbAdapter — bridges the Rust atlas-db NAPI binding to Atlas.
 */

import { createRequire } from "node:module";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import {
	E_ARRAY_PARAM,
	E_ATLAS_DB_DRIVER_NOT_FOUND,
	E_ATLAS_INVALID_PRAGMA,
} from "../errors.js";
import { emitDbQuery, hasDbQueryListeners } from "../events.js";
import type { ReamDatabase as NapiReamDatabase } from "../native/generated.js";
import { makeTransactionQueryBuilders } from "../query/DatabaseQueryBuilder.js";
import {
	assertNotDryRun,
	assertReadOnlyInDryRun,
} from "../schema/dryRunScope.js";
import {
	type AfterHook,
	makeNestedTransactionFn,
	makeTrxEvents,
	runAfterHooks,
	runManaged,
	type TransactionClient,
	transactionFinished,
} from "../Transaction.js";
import { dialectFromUrl } from "../utils/dialectFromUrl.js";
import { isDevelopmentEnvironment } from "../utils/environment.js";
import { fromNativeError, nativeCall } from "../utils/nativeErrors.js";
import { ATLAS_PACKAGE_NAME, nativeRemedy } from "../utils/nativePackage.js";
import { TRANSACTION_BRAND } from "../utils/transactionBrand.js";
import {
	missingFunctions,
	nativeBinarySuffix,
} from "../vendor/nativeBinary.js";
import { createListen, type ListenFn } from "./listen.js";

/**
 * JSON replacer for the napi boundary. `BigInt` throws in a plain
 * `JSON.stringify` and a `Uint8Array`/`Buffer` serializes to a useless
 * index-map, so both are wrapped in envelopes the Rust side decodes and binds
 * losslessly: `{"$bigint": "123"}` → i64, `{"$bytes": "<base64>"}` → BLOB/BYTEA.
 *
 * The bytes are read from the holder (`this[key]`), not from `value`: a
 * `Buffer` has its own `toJSON()`, which `JSON.stringify` calls before the
 * replacer, so `value` is already `{"type":"Buffer","data":[…]}` and a Buffer
 * was bound as that JSON text instead of as bytes.
 */
function napiReplacer(
	this: Record<string, unknown>,
	key: string,
	value: unknown,
): unknown {
	if (typeof value === "bigint") return { $bigint: value.toString() };
	const raw = this[key];
	if (raw instanceof Uint8Array) {
		return { $bytes: Buffer.from(raw).toString("base64") };
	}
	return value;
}

/** The keys the boundary reserves for its envelopes. */
const ENVELOPE_KEYS = new Set(["$bigint", "$bytes", "$json"]);

/** Whether `value` has the shape of a boundary envelope: one reserved key. */
function isEnvelopeShaped(value: unknown): value is Record<string, unknown> {
	if (typeof value !== "object" || value === null || Array.isArray(value)) {
		return false;
	}
	const keys = Object.keys(value);
	return (
		keys.length === 1 && keys[0] !== undefined && ENVELOPE_KEYS.has(keys[0])
	);
}

/**
 * Parameters as the JSON the binder reads. A data object that has the shape
 * of an envelope (`{"$bigint": "42"}` stored in a column) used to be decoded
 * as one and bound as the integer 42; it is escaped as `{"$json": <object>}`,
 * which the binder unwraps once and binds as the JSON it is. Only a real
 * `BigInt`/`Uint8Array` becomes an envelope (see {@link napiReplacer}).
 */
function paramsJson(params: readonly unknown[]): string {
	return JSON.stringify(escapeEnvelopeShapes(params), napiReplacer);
}

function escapeEnvelopeShapes(params: readonly unknown[]): unknown[] {
	return params.map((value) =>
		isEnvelopeShaped(value) ? { $json: value } : value,
	);
}

/**
 * Resolve each cell's envelope in the rows the decoder sent, in place: a
 * BLOB/BYTEA cell arrives as `{"$bytes": "<base64>"}` and becomes a
 * `Uint8Array`; a JSON cell whose document has the shape of an envelope
 * arrives escaped as `{"$json": <document>}` and is unwrapped. Only a cell is
 * looked at, never the inside of a JSON document: the old reviver turned any
 * stored `{"$bytes": "AAAA"}`, at any depth, into bytes.
 */
function reviveRows(rows: unknown): void {
	if (!Array.isArray(rows)) return;
	for (const row of rows) {
		if (typeof row !== "object" || row === null) continue;
		for (const column of Object.keys(row)) {
			const cell: unknown = Reflect.get(row, column);
			if (!isEnvelopeShaped(cell)) continue;
			if (typeof cell.$bytes === "string") {
				Reflect.set(
					row,
					column,
					Uint8Array.from(Buffer.from(cell.$bytes, "base64")),
				);
			} else if ("$json" in cell) {
				Reflect.set(row, column, cell.$json);
			}
		}
	}
}

/**
 * Refuse an array bound as ONE parameter.
 *
 * The binder has no array arm, so an array reached its catch-all and was bound
 * as the JSON text `["a","b"]`. On SQLite that is merely wrong; on Postgres,
 * `WHERE id = ANY($1)` makes the server read those text bytes as a binary array
 * header, and it reports a dimension count read out of whatever happened to be
 * there — a different number on every run. Silently sending bytes the server
 * misreads is the failure this replaces.
 *
 * Expanding the list is the answer, and it is what Lucid does: `whereIn` emits
 * `IN ($1, $2, …)` with one placeholder per value. So this names `whereIn`
 * rather than teaching the binder a shape the query builder never produces.
 *
 * Only the TOP level is checked: a nested array is a JSON value inside an
 * object being bound to a `json`/`jsonb` column, which is legitimate.
 *
 * A column declared `@Column({ type: 'json' })` never reaches here as an array:
 * the repository serialises it on the way down, the way it lowers a date
 * column. This fires for the list that was meant to be an `IN`, and for a raw
 * query with no entity behind it to say what the column holds.
 */
function assertNoArrayParams(params: readonly unknown[] | undefined): void {
	if (!params) return;
	for (const [index, value] of params.entries()) {
		if (!Array.isArray(value)) continue;
		throw new E_ARRAY_PARAM([index + 1]);
	}
}

/** One `(sql, params)` pair passed to `runInTransaction`. */
export interface BatchStatement {
	sql: string;
	params?: unknown[];
}

/**
 * Transaction isolation level — Lucid-compatible names. Set when the
 * transaction starts, as knex does: `BEGIN ISOLATION LEVEL ...` on Postgres,
 * `SET TRANSACTION ISOLATION LEVEL ...` just before `BEGIN` on MySQL. Ignored
 * on SQLite (serializable by default, no such statement — same as Lucid).
 */
export type IsolationLevel =
	| "read uncommitted"
	| "read committed"
	| "repeatable read"
	| "serializable";

/** Options for {@link AsyncDatabaseConnection.transaction}. Mirrors Lucid. */
export interface TransactionOptions {
	isolationLevel?: IsolationLevel;
}

/**
 * Context a caller can attach to a statement so the `db:query` event can say
 * where it came from. Optional everywhere — a connection that ignores it stays
 * a valid `AsyncDatabaseConnection`, which is what lets test doubles skip it.
 */
export interface QueryMeta {
	/** Entity class name, when the statement came from a repository/model. */
	model?: string;
	/** The call that produced it (`exec`, `first`, `paginate`, …). */
	method?: string;
	/** True for schema statements. */
	ddl?: boolean;
	/**
	 * Force emission for this statement even when the connection has
	 * `debug: false` — this is what `ModelQuery.debug()` sets.
	 */
	debug?: boolean;
	/**
	 * Arbitrary metadata attached to the `db:query` event (Adonis Lucid
	 * `reporterData`) — request id, user id, feature flag, … — for listeners.
	 */
	reporterData?: Record<string, unknown>;
	/**
	 * Server-side statement timeout in ms (Lucid `timeout(ms, { cancel: true })`).
	 * Routes to the driver's `statement_timeout` (Postgres) / `MAX_EXECUTION_TIME`
	 * (MySQL SELECT) so the server aborts the query — not just the client race.
	 */
	serverTimeoutMs?: number;
}

/** Per-connection observability settings (Lucid's `debug` connection option). */
export interface ObservabilityOptions {
	/**
	 * Emit a `db:query` event for every statement on this connection. Off by
	 * default: it costs a timing pair per query, and nothing is emitted anyway
	 * unless something subscribed via `onDbQuery`.
	 */
	debug?: boolean;
	/**
	 * Report every statement, not only the debug ones. Defaults to whether the
	 * process runs in development (`REAM_ENV`, else `NODE_ENV`).
	 *
	 * NAMED DEVIATION — upstream emits `db:query` only for a debug connection or
	 * query, so a development profiler shows "0 queries" on a page that ran
	 * twelve. In development every statement is reported, each event saying
	 * whether debug asked for it (`event.debug`), and the console printer keeps
	 * printing only those. Production and tests are unchanged.
	 */
	observeAll?: boolean;
	/** Connection name, reported on each event so multi-connection apps can tell them apart. */
	connectionName?: string;
}

/** Async database connection backed by Rust (sqlx). */
export interface AsyncDatabaseConnection {
	/** The dialect this connection targets — derived from the URL scheme at connect time. */
	readonly dialect: "sqlite" | "postgres" | "mysql";
	query<T = Record<string, unknown>>(
		sql: string,
		params?: unknown[],
		meta?: QueryMeta,
	): Promise<T[]>;
	execute(
		sql: string,
		params?: unknown[],
		meta?: QueryMeta,
	): Promise<{ rowsAffected: number; lastInsertId?: number }>;
	/**
	 * Run every statement in `batch` atomically inside a single sqlx transaction.
	 * Either every statement commits or none do — used by MigrationRunner to
	 * wrap `up()` / `down()` SQL together with the `ream_migrations` bookkeeping.
	 */
	runInTransaction(batch: readonly BatchStatement[]): Promise<number>;
	/**
	 * Open an INTERACTIVE transaction pinned to one pooled connection — Lucid's
	 * `db.transaction`. Manual when called with no callback (you drive
	 * `commit()`/`rollback()`), managed when given one (auto commit on success,
	 * rollback on throw). Every `execute`/`query` on the trx runs on that same
	 * connection, so a read-then-decide-then-write (gap-free numbering,
	 * multi-statement create/update/delete) is genuinely atomic — unlike pulling
	 * BEGIN/COMMIT through the pool, which scatters statements across connections.
	 *
	 * Optional — mirrors `DatabaseConnection.transaction?`. Real napi connections
	 * (`createNapiConnection`) always provide it; the standalone `transaction()`
	 * helper guards on `typeof db.transaction === "function"` at runtime, so the
	 * member is optional by design. Keeping it optional lets test doubles satisfy
	 * the interface without forging a `TransactionClient` (whose brand symbol is
	 * intentionally not exported, so it can't be constructed outside the package).
	 */
	transaction?(): Promise<TransactionClient>;
	transaction?(options: TransactionOptions): Promise<TransactionClient>;
	transaction?<T>(
		callback: (trx: TransactionClient) => Promise<T> | T,
		options?: TransactionOptions,
	): Promise<T>;
	/**
	 * Subscribe to a PostgreSQL channel (`LISTEN`) on a connection of its own,
	 * outside the pool; resolves to the function that stops the subscription.
	 * `NOTIFY` goes through `execute` like any statement. Rejects with
	 * `E_ATLAS_LISTEN_UNSUPPORTED` on SQLite and MySQL.
	 *
	 *     const stop = await db.listen('jobs', (payload) => wake(payload))
	 *     await db.execute("SELECT pg_notify('jobs', ?)", [id])
	 *     await stop()
	 *
	 * Optional for the same reason as {@link transaction}: real napi
	 * connections always provide it.
	 */
	listen?: ListenFn;
	close(): Promise<void>;
	ping(): Promise<void>;
}

/**
 * What the `db.<platform>.node` binary exports.
 *
 * `ReamDatabase` and `ReamTransaction` come from `../native/generated.js`,
 * derived from the `#[napi]` items themselves, so neither can drift from the
 * Rust the way the restatement that used to sit here silently did. Run
 * `pnpm build:napi-types` after touching one of those signatures.
 *
 * Only `connect` is named: the class is a `#[napi(factory)]`, so there is no
 * usable constructor to reach for even though the binary exports the class.
 */
interface NapiModule {
	ReamDatabase: { connect: typeof NapiReamDatabase.connect };
}

/**
 * What a loaded `db.<platform>.node` lacks of {@link NapiModule}, by name.
 *
 * A stale build, or one from another version, loads just as well as the right
 * one and would otherwise fail on the first connect with "connect is not a
 * function", far from the load.
 */
function missingDbExports(value: unknown): string[] {
	if (
		typeof value !== "object" ||
		value === null ||
		!("ReamDatabase" in value)
	) {
		return ["ReamDatabase"];
	}
	return missingFunctions(value.ReamDatabase, ["connect"]).map(
		(name) => `ReamDatabase.${name}`,
	);
}

function isNapiModule(value: unknown): value is NapiModule {
	return missingDbExports(value).length === 0;
}

/** Connection retry / timeout knobs (see {@link createNapiConnection}). */
export interface ConnectRetryOptions {
	/** Extra attempts if the initial connect fails (default 0 — single attempt). */
	retries?: number;
	/** Base backoff in ms between attempts; grows exponentially, capped at 30s (default 200). */
	backoffMs?: number;
	/**
	 * Per-attempt acquire timeout in ms (sqlx `acquire_timeout`). sqlx already
	 * retries connection establishment internally up to this window (~30s by
	 * default), so lower it to make each retry give up faster.
	 */
	timeoutMs?: number;
}

/**
 * Connect to a database via the Rust NAPI driver.
 *
 *   const db = await createNapiConnection('sqlite:data/app.db')
 *   const db = await createNapiConnection('postgres://user:pass@host/db')
 *   const db = await createNapiConnection('mysql://user:pass@host/db')
 */
export async function createNapiConnection(
	url: string,
	poolMin = 1,
	poolMax = 10,
	pragmas?: Record<string, string | number>,
	retry?: ConnectRetryOptions,
	observability: ObservabilityOptions = {},
): Promise<AsyncDatabaseConnection> {
	const {
		debug = false,
		connectionName,
		observeAll = isDevelopmentEnvironment(),
	} = observability;
	// Throws with the underlying cause if the binary can't be loaded.
	const native = loadNativeDb();

	// Validate sqlite pragmas before crossing the NAPI boundary.
	// PRAGMA syntax doesn't take bound parameters — the Rust side will
	// interpolate the (key, value) pair into the statement, so the
	// alphabet is locked to `[A-Za-z0-9_]+` on both sides. Failing
	// here gives a clearer error than a Rust panic in `after_connect`.
	const dialect = dialectFromUrl(url);
	if (dialect === "sqlite" && pragmas) {
		const safe = /^[A-Za-z0-9_]+$/;
		for (const [key, value] of Object.entries(pragmas)) {
			if (!safe.test(key)) {
				throw new E_ATLAS_INVALID_PRAGMA([
					`[ATLAS] Invalid sqlite pragma key: ${JSON.stringify(key)}`,
				]);
			}
			if (!safe.test(String(value))) {
				throw new E_ATLAS_INVALID_PRAGMA([
					`[ATLAS] Invalid sqlite pragma value for '${key}': ${JSON.stringify(value)}`,
				]);
			}
		}
	}
	// Pragmas are pushed THROUGH the NAPI boundary so the Rust side can
	// wire them into `SqliteConnectOptions::pragma()`. That's the only
	// path that guarantees every connection sqlx opens for the pool
	// starts in the requested journal_mode / synchronous state — running
	// PRAGMA from the query path can silently no-op when the first
	// pooled connection already claimed the journal in another mode.
	const pragmaList: Array<[string, string]> | undefined =
		dialect === "sqlite" && pragmas
			? Object.entries(pragmas).map(([k, v]): [string, string] => [
					k,
					String(v),
				])
			: undefined;

	const db = await nativeCall(() =>
		native.ReamDatabase.connect(
			url,
			poolMin,
			poolMax,
			pragmaList,
			retry?.retries,
			retry?.backoffMs,
			retry?.timeoutMs,
		),
	);

	const notifications = createListen(
		dialect,
		() => db.listener(),
		fromNativeError,
	);

	// Build a TransactionClient bound to a freshly-acquired, pinned connection.
	// `db.begin()` acquires ONE connection and issues BEGIN on it; every call
	// here routes to that same connection until commit/rollback hands it back.
	async function openPinned(
		isolationLevel?: IsolationLevel,
	): Promise<TransactionClient> {
		assertNotDryRun("transaction");
		const native = await nativeCall(() => db.begin(isolationLevel));
		// Root (non-nested) transaction: after-hooks fire once the underlying
		// COMMIT / ROLLBACK is durable (Lucid `trx.after(...)`), errors swallowed.
		// Flipped by whichever of commit/rollback runs first (Lucid isCompleted).
		let completed = false;
		const commitHooks: AfterHook[] = [];
		const rollbackHooks: AfterHook[] = [];
		const evt = makeTrxEvents();
		const settledWithoutCommit = async (): Promise<void> => {
			completed = true;
			evt.emit("rollback");
			await runAfterHooks(rollbackHooks);
		};
		const base = {
			dialect,
			// Statements on the pinned connection are observed like the pool's,
			// flagged `inTransaction`. SAVEPOINT / RELEASE of a nested transaction
			// go through here too; BEGIN, COMMIT and ROLLBACK are driver calls,
			// not statements, and surface as the client's commit/rollback events.
			async execute(
				sql: string,
				params: unknown[] = [],
				meta?: QueryMeta,
			): Promise<{ rowsAffected: number; lastInsertId?: number }> {
				return observed(sql, params, meta, true, async () => {
					assertNoArrayParams(params);
					const json = await nativeCall(() =>
						native.execute(sql, paramsJson(params)),
					);
					const r = JSON.parse(json);
					return {
						rowsAffected: Number(r.rows_affected),
						lastInsertId:
							r.last_insert_id == null ? undefined : Number(r.last_insert_id),
					};
				});
			},
			async query<T = Record<string, unknown>>(
				sql: string,
				params: unknown[] = [],
				meta?: QueryMeta,
			): Promise<T[]> {
				return observed(sql, params, meta, true, async () => {
					assertNoArrayParams(params);
					const json = await nativeCall(() =>
						native.query(sql, paramsJson(params)),
					);
					const rows = JSON.parse(json);
					reviveRows(rows);
					return rows;
				});
			},
			get isCompleted(): boolean {
				return completed;
			},
			async commit(): Promise<void> {
				if (completed) throw transactionFinished();
				try {
					await nativeCall(() => native.commit());
				} catch (err) {
					// The native side gives the connection up before COMMIT, so a
					// failed COMMIT (a deferred constraint, an aborted transaction)
					// leaves nothing committed and nothing open: end the client as
					// rolled back, as Lucid emits 'rollback' (see `after`).
					await settledWithoutCommit();
					throw err;
				}
				completed = true;
				evt.emit("commit"); // synchronous EventEmitter notification (Lucid trx.on)
				await runAfterHooks(commitHooks);
			},
			async rollback(): Promise<void> {
				if (completed) throw transactionFinished();
				try {
					await nativeCall(() => native.rollback());
				} finally {
					await settledWithoutCommit();
				}
			},
			after(event: "commit" | "rollback", cb: AfterHook): void {
				(event === "commit" ? commitHooks : rollbackHooks).push(cb);
			},
			on: evt.on,
			once: evt.once,
			off: evt.off,
			isNested: false,
			[TRANSACTION_BRAND]: true as const,
		};
		// Lucid: the transaction client is also a query-builder entry point
		// (trx.table()/from()/insertQuery()), routed through THIS pinned connection.
		// `trx.transaction()` opens a SAVEPOINT-backed nested client on this one.
		const client: TransactionClient = Object.assign(
			base,
			makeTransactionQueryBuilders(base, dialect),
			{ transaction: makeNestedTransactionFn(() => client) },
		);
		return client;
	}

	// Lucid-compatible `transaction`: managed when given a callback (auto
	// commit / rollback), manual when not (caller drives commit/rollback).
	function transaction(): Promise<TransactionClient>;
	function transaction(options: TransactionOptions): Promise<TransactionClient>;
	function transaction<T>(
		callback: (trx: TransactionClient) => Promise<T> | T,
		options?: TransactionOptions,
	): Promise<T>;
	async function transaction<T>(
		arg1?: TransactionOptions | ((trx: TransactionClient) => Promise<T> | T),
		arg2?: TransactionOptions,
	): Promise<TransactionClient | T> {
		const callback = typeof arg1 === "function" ? arg1 : undefined;
		const options = typeof arg1 === "function" ? arg2 : arg1;
		const trx = await openPinned(options?.isolationLevel);
		if (!callback) return trx;
		return runManaged(trx, callback);
	}

	/**
	 * Run `fn`, emitting a `db:query` event around it when observation is on.
	 *
	 * The fast path is a single boolean pair: with no listeners, or with debug
	 * off and no per-query override, this adds nothing but the check. The event
	 * is emitted on failure too — a slow query that then throws is exactly the
	 * one worth seeing.
	 */
	async function observed<T>(
		sql: string,
		params: unknown[],
		meta: QueryMeta | undefined,
		inTransaction: boolean,
		fn: () => Promise<T>,
	): Promise<T> {
		const asked = debug || meta?.debug === true;
		if (!(asked || observeAll) || !hasDbQueryListeners()) return fn();

		const startedAt = performance.now();
		try {
			const result = await fn();
			emitDbQuery({
				sql,
				bindings: params,
				duration: performance.now() - startedAt,
				connection: connectionName,
				model: meta?.model,
				method: meta?.method,
				ddl: meta?.ddl,
				inTransaction,
				debug: asked,
				reporterData: meta?.reporterData,
			});
			return result;
		} catch (error) {
			emitDbQuery({
				sql,
				bindings: params,
				duration: performance.now() - startedAt,
				connection: connectionName,
				model: meta?.model,
				method: meta?.method,
				ddl: meta?.ddl,
				inTransaction,
				debug: asked,
				error: error instanceof Error ? error : new Error(String(error)),
				reporterData: meta?.reporterData,
			});
			throw error;
		}
	}

	return {
		dialect,
		transaction,
		async query<T = Record<string, unknown>>(
			sql: string,
			params: unknown[] = [],
			meta?: QueryMeta,
		): Promise<T[]> {
			assertReadOnlyInDryRun(sql);
			return observed(sql, params, meta, false, async () => {
				assertNoArrayParams(params);
				const encoded = paramsJson(params);
				const timeoutMs = meta?.serverTimeoutMs;
				const json = await nativeCall(() =>
					timeoutMs != null
						? db.queryTimed(sql, encoded, timeoutMs)
						: db.query(sql, encoded),
				);
				const rows = JSON.parse(json);
				reviveRows(rows);
				return rows;
			});
		},

		async execute(
			sql: string,
			params: unknown[] = [],
			meta?: QueryMeta,
		): Promise<{ rowsAffected: number; lastInsertId?: number }> {
			assertNotDryRun("execute", sql);
			return observed(sql, params, meta, false, async () => {
				assertNoArrayParams(params);
				const encoded = paramsJson(params);
				const timeoutMs = meta?.serverTimeoutMs;
				const json = await nativeCall(() =>
					timeoutMs != null
						? db.executeTimed(sql, encoded, timeoutMs)
						: db.execute(sql, encoded),
				);
				const r = JSON.parse(json);
				return {
					rowsAffected: Number(r.rows_affected),
					lastInsertId:
						r.last_insert_id == null ? undefined : Number(r.last_insert_id),
				};
			});
		},

		async runInTransaction(batch: readonly BatchStatement[]): Promise<number> {
			assertNotDryRun("runInTransaction");
			// Rust side expects `[[sql, params], ...]`
			const payload = batch.map((s) => [
				s.sql,
				escapeEnvelopeShapes(s.params ?? []),
			]);
			const batchJson = JSON.stringify(payload, napiReplacer);
			return nativeCall(() => db.runInTransaction(batchJson));
		},

		listen: notifications.listen,

		async close(): Promise<void> {
			await notifications.close();
			await nativeCall(() => db.close());
		},

		async ping(): Promise<void> {
			await nativeCall(() => db.ping());
		},
	};
}

// dialectFromUrl moved to ../utils/dialectFromUrl.ts — single source of truth
// shared with AtlasProvider.

/** Whether `cause` is Node's "no such module" (and not a module that failed to load). */
function isModuleNotFound(cause: unknown): boolean {
	return (
		cause instanceof Error && Reflect.get(cause, "code") === "MODULE_NOT_FOUND"
	);
}

/** The refusal for a driver that did not load; the load error is its `cause`. */
function driverUnavailable(
	suffix: string | undefined,
	platformPackage: string | undefined,
	cause?: unknown,
): InstanceType<typeof E_ATLAS_DB_DRIVER_NOT_FOUND> {
	return new E_ATLAS_DB_DRIVER_NOT_FOUND(
		[
			`Rust database driver not available. Fix: ${nativeRemedy("db", suffix, platformPackage)}`,
		],
		{ cause },
	);
}

/**
 * Load the database driver, `db.<suffix>.node`: from the package root, where
 * a checkout builds it (`pnpm build:napi`), or, when that file is absent, from
 * the platform package `@c9up/atlas-<suffix>`, which carries it beside the
 * query compiler.
 *
 * The query compiler goes through the vendored loader, which only knows
 * `index.<suffix>.node`; this is the same order for the other binary. A local
 * file that exists but fails to load is reported, never replaced by the
 * installed one: that is a broken build to fix. The platform package has no
 * `exports`, so its `db.<suffix>.node` resolves as a subpath.
 */
function loadNativeDb(): NapiModule {
	const suffix = nativeBinarySuffix();
	if (suffix === undefined) throw driverUnavailable(suffix, undefined);
	const local = `db.${suffix}.node`;
	const nodeRequire = createRequire(import.meta.url);
	let loaded: unknown;
	let platformPackage: string | undefined;
	try {
		// The package root is two levels up, from src/adapters and dist/adapters alike.
		loaded = nodeRequire(
			join(dirname(fileURLToPath(import.meta.url)), "..", "..", local),
		);
	} catch (cause) {
		if (!isModuleNotFound(cause)) {
			throw driverUnavailable(suffix, undefined, cause);
		}
		platformPackage = `${ATLAS_PACKAGE_NAME}-${suffix}`;
		try {
			loaded = nodeRequire(`${platformPackage}/${local}`);
		} catch (packageCause) {
			throw driverUnavailable(suffix, platformPackage, packageCause);
		}
	}
	if (isNapiModule(loaded)) return loaded;
	const fix =
		platformPackage === undefined
			? "rebuild it: cd packages/atlas && pnpm build:napi"
			: `install the version of ${platformPackage} that ${ATLAS_PACKAGE_NAME} pins`;
	throw new E_ATLAS_DB_DRIVER_NOT_FOUND([
		`Rust database driver ${platformPackage ?? "at the package root"} (${local}) loaded, but it lacks ${missingDbExports(loaded).join(", ")}: ` +
			`it is stale or from another version. Fix: ${fix}.`,
	]);
}
