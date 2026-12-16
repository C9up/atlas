/**
 * Transaction — wraps database operations in BEGIN/COMMIT/ROLLBACK.
 *
 * @implements MISS-1
 */

import { randomBytes } from "node:crypto";
import { EventEmitter } from "node:events";
import type {
	QueryMeta,
	TransactionOptions,
} from "./adapters/NapiDbAdapter.js";
import type { DatabaseConnection } from "./BaseRepository.js";
import { E_ATLAS_TRANSACTION_FINISHED } from "./errors.js";
import {
	makeTransactionQueryBuilders,
	type TransactionQueryBuilders,
} from "./query/DatabaseQueryBuilder.js";
import { type AtlasDialect, getAtlasDialect } from "./query/native.js";
import {
	isTransactionClient,
	TRANSACTION_BRAND,
} from "./utils/transactionBrand.js";

/** A post-commit / post-rollback side effect (Lucid `trx.after(...)`). */
export type AfterHook = () => void | Promise<void>;

export interface TransactionClient
	extends Omit<DatabaseConnection, "query">,
		TransactionQueryBuilders {
	/**
	 * The dialect of the connection the transaction runs on. A repository built
	 * directly on the transaction compiles for it, whatever the process-wide
	 * default is.
	 */
	readonly dialect: AtlasDialect;
	commit(): Promise<void>;
	rollback(): Promise<void>;
	/**
	 * Whether this transaction has already committed or rolled back (Lucid
	 * `trx.isCompleted`).
	 *
	 * A helper handed a transaction cannot otherwise tell whether it is still
	 * usable, and issuing a statement on a finished one fails at the driver with
	 * an error that says nothing about the transaction.
	 */
	readonly isCompleted: boolean;
	/**
	 * Register a side effect to run AFTER the transaction is durable (Lucid
	 * `trx.after('commit' | 'rollback', cb)`). A `commit` hook fires only once the
	 * ROOT transaction commits — inside a nested (SAVEPOINT) transaction it is
	 * forwarded to the parent, so a later outer rollback never runs it (named
	 * deviation: Lucid runs it at the savepoint's RELEASE). Errors
	 * thrown by a hook are swallowed (the caller already saw the transaction
	 * succeed).
	 *
	 * A `rollback` hook also runs when `commit()` fails (COMMIT or RELEASE
	 * refused by the server): the transaction is then over and nothing of it
	 * was kept. Named deviation from Lucid, which emits `rollback` there so
	 * models drop the transaction, but never runs its `after('rollback')`
	 * hooks: a hook that undoes a side effect must run whenever the data was
	 * not committed.
	 */
	after(event: "commit" | "rollback", cb: AfterHook): void;
	/**
	 * Subscribe to the client's `commit`/`rollback` EventEmitter (Lucid — the trx
	 * client IS a Node EventEmitter). These are SYNCHRONOUS, pre-hook notifications
	 * fired the moment this client commits/rolls back — DISTINCT from {@link after},
	 * which are durable post-commit hooks that forward to the root when nested.
	 */
	on(event: "commit" | "rollback", cb: AfterHook): this;
	/** One-shot {@link on} (Lucid/Node EventEmitter `once`). */
	once(event: "commit" | "rollback", cb: AfterHook): this;
	/** Remove a listener added via {@link on}/{@link once} (Node EventEmitter `off`). */
	off(event: "commit" | "rollback", cb: AfterHook): this;
	/**
	 * Open a nested transaction (Lucid `const sp = await trx.transaction()`),
	 * implemented as a SAVEPOINT on the same pinned connection. Managed when given
	 * a callback (auto RELEASE / ROLLBACK TO), manual otherwise. Works on all three
	 * dialects — MySQL's SAVEPOINT statements (which can't be prepared) route
	 * through the text protocol in the napi layer.
	 */
	transaction(): Promise<TransactionClient>;
	transaction(options: TransactionOptions): Promise<TransactionClient>;
	transaction<T>(
		callback: (trx: TransactionClient) => Promise<T> | T,
		options?: TransactionOptions,
	): Promise<T>;
	readonly isNested: boolean;
	readonly [TRANSACTION_BRAND]: true;
}

/**
 * Build the overloaded `transaction()` method for a client. Managed when given a
 * callback (auto RELEASE / ROLLBACK TO), manual otherwise — both open a SAVEPOINT
 * on `getParent()`. The impl signature is deliberately broader than the overloads.
 *
 * Sibling nested transactions of one client run one after the other, as knex
 * chains them (`outerTx._lastChild`): the next one opens its SAVEPOINT only
 * once the previous one committed or rolled back. Savepoints are a stack on
 * one connection, so two open at once would interleave, and the first one's
 * ROLLBACK TO would also destroy the second. As in knex, a manual sibling left
 * open holds the next one back until it settles.
 */
export function makeNestedTransactionFn(getParent: () => TransactionClient) {
	// Settles when the last sibling opened through this client settles.
	let lastChild: Promise<void> = Promise.resolve();
	async function openAfterSiblings(): Promise<TransactionClient> {
		const parent = getParent();
		if (parent.isCompleted) throw transactionFinished();
		const previous = lastChild;
		let settled: () => void = () => {};
		lastChild = new Promise<void>((resolve) => {
			settled = resolve;
		});
		await previous;
		let sp: TransactionClient;
		try {
			sp = await openSavepoint(parent);
		} catch (err) {
			settled();
			throw err;
		}
		sp.once("commit", settled);
		sp.once("rollback", settled);
		return sp;
	}
	function tx(): Promise<TransactionClient>;
	function tx(options: TransactionOptions): Promise<TransactionClient>;
	function tx<T>(
		callback: (trx: TransactionClient) => Promise<T> | T,
		options?: TransactionOptions,
	): Promise<T>;
	function tx(
		arg1?:
			| TransactionOptions
			| ((trx: TransactionClient) => Promise<unknown> | unknown),
		// Isolation is a root-transaction setting: knex sends none for a
		// savepoint either.
		_options?: TransactionOptions,
	): Promise<unknown> {
		const callback = typeof arg1 === "function" ? arg1 : undefined;
		return callback
			? openAfterSiblings().then((sp) => runManaged(sp, callback))
			: openAfterSiblings();
	}
	return tx;
}

/**
 * The managed form of every transaction client, root or nested: run the
 * callback, commit when it returns, roll back when it throws.
 *
 * A callback may settle the transaction itself (`await trx.commit()`, or
 * `trx.rollback()` to give up without throwing). Lucid then commits only
 * `!transaction.isCompleted`, and the call returns the callback's value: a
 * second COMMIT would reject a write that succeeded, and a second RELEASE of
 * the same savepoint fails on the server, which on PostgreSQL aborts the
 * whole outer transaction.
 */
export async function runManaged<T>(
	trx: TransactionClient,
	callback: (trx: TransactionClient) => Promise<T> | T,
): Promise<T> {
	try {
		const result = await callback(trx);
		if (!trx.isCompleted) await trx.commit();
		return result;
	} catch (err) {
		if (!trx.isCompleted) {
			try {
				await trx.rollback();
			} catch {
				/* best-effort: the callback's error is the one to report */
			}
		}
		throw err;
	}
}

/**
 * Open a SAVEPOINT-backed nested transaction client on `parent`. Shared by the
 * standalone {@link transaction} helper, `trx.transaction()`, and the napi pinned
 * client. Commit RELEASEs the savepoint and forwards hooks to the parent (a
 * nested commit isn't durable until the root commits); rollback does ROLLBACK TO
 * + RELEASE and fires the local rollback hooks.
 */
export async function openSavepoint(
	parent: TransactionClient,
): Promise<TransactionClient> {
	const name = `sp_${randomBytes(6).toString("hex")}`;
	await parent.execute(`SAVEPOINT ${name}`, []);
	const commitHooks: AfterHook[] = [];
	const rollbackHooks: AfterHook[] = [];
	const evt = makeTrxEvents();
	// Flipped by whichever of commit/rollback runs first, so a helper handed
	// this client can tell whether it is still usable (Lucid `isCompleted`).
	let completed = false;
	// A savepoint is over once it committed or rolled back, or once the
	// transaction holding it did (knex `isCompleted()` also asks `outerTx`).
	// Its statements would otherwise land in the parent, and be committed with
	// it, after the caller was told this level was finished.
	const isCompleted = (): boolean => completed || parent.isCompleted;
	const assertOpen = (): void => {
		if (isCompleted()) throw transactionFinished();
	};
	const settledWithoutCommit = async (): Promise<void> => {
		completed = true;
		evt.emit("rollback");
		await runAfterHooks(rollbackHooks);
	};
	const base = {
		dialect: parent.dialect,
		async execute(
			sql: string,
			params?: unknown[],
			meta?: QueryMeta,
		): Promise<{ rowsAffected: number; lastInsertId?: number }> {
			assertOpen();
			return parent.execute(sql, params, meta);
		},
		async query<T = Record<string, unknown>>(
			sql: string,
			params?: unknown[],
			meta?: QueryMeta,
		): Promise<T[]> {
			assertOpen();
			return parent.query<T>(sql, params, meta);
		},
		get isCompleted(): boolean {
			return isCompleted();
		},
		async commit(): Promise<void> {
			assertOpen();
			try {
				await parent.execute(`RELEASE SAVEPOINT ${name}`, []);
			} catch (err) {
				// The RELEASE failed (on PostgreSQL: a statement of this level
				// failed and the transaction is aborted). The savepoint's work
				// is not kept: undo it so the parent can go on, and end this
				// level as rolled back (see `after`).
				try {
					await parent.execute(`ROLLBACK TO SAVEPOINT ${name}`, []);
					await parent.execute(`RELEASE SAVEPOINT ${name}`, []);
				} catch {
					/* best-effort: the parent reports its own state */
				}
				await settledWithoutCommit();
				throw err;
			}
			completed = true;
			evt.emit("commit"); // synchronous EventEmitter notification (this savepoint)
			// NAMED DEVIATION from Lucid, kept by decision (bug 107): Lucid runs
			// a nested client's after('commit') hooks right after its RELEASE
			// SAVEPOINT, even if the root rolls back later. Here they are handed
			// to the parent and run only once the root commits, and are dropped
			// if it rolls back (the forwarded after('rollback') hooks run then):
			// a hook never claims "committed" for data that is not durable. The
			// client's own 'commit' event, above, still fires at RELEASE, as in
			// Lucid.
			for (const hook of commitHooks) parent.after("commit", hook);
			for (const hook of rollbackHooks) parent.after("rollback", hook);
		},
		async rollback(): Promise<void> {
			assertOpen();
			try {
				await parent.execute(`ROLLBACK TO SAVEPOINT ${name}`, []);
				try {
					await parent.execute(`RELEASE SAVEPOINT ${name}`, []);
				} catch {
					/* best-effort — the savepoint is already logically unwound */
				}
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
		isNested: true,
		[TRANSACTION_BRAND]: true as const,
	};
	const trx: TransactionClient = Object.assign(
		base,
		makeTransactionQueryBuilders(base, parent.dialect),
		{ transaction: makeNestedTransactionFn(() => trx) },
	);
	return trx;
}

/**
 * The refusal of a statement, a commit or a rollback on a transaction client
 * that is already over: the same error the native pinned transaction raises.
 */
export function transactionFinished(): Error {
	return new E_ATLAS_TRANSACTION_FINISHED(["transaction already finished"]);
}

/**
 * Run every registered after-hook, swallowing errors — a post-commit side
 * effect must never surface a failure on a transaction the caller already saw
 * commit (Lucid parity). Shared with the napi adapter's pinned-transaction path.
 */
export async function runAfterHooks(hooks: AfterHook[]): Promise<void> {
	for (const hook of hooks) {
		try {
			await hook();
		} catch {
			/* swallowed — the transaction already succeeded */
		}
	}
}

/**
 * The `on`/`once`/`off` EventEmitter surface for a transaction client, plus an
 * internal `emit` the client fires at commit/rollback. Distinct from `after`
 * hooks: these are synchronous, per-client, pre-hook notifications (Lucid — the
 * trx client is a Node EventEmitter). `on`/`once`/`off` return the client for
 * chaining via their `this` binding.
 */
export function makeTrxEvents(): {
	on(
		this: TransactionClient,
		e: "commit" | "rollback",
		cb: AfterHook,
	): TransactionClient;
	once(
		this: TransactionClient,
		e: "commit" | "rollback",
		cb: AfterHook,
	): TransactionClient;
	off(
		this: TransactionClient,
		e: "commit" | "rollback",
		cb: AfterHook,
	): TransactionClient;
	emit(e: "commit" | "rollback"): void;
} {
	const ee = new EventEmitter();
	// Every model bound with `useTransaction` listens for the settle events, so
	// a transaction that saves more than ten instances is normal use, not a
	// leak (Lucid lifts the limit for the same reason).
	ee.setMaxListeners(0);
	return {
		on(e, cb) {
			ee.on(e, cb);
			return this;
		},
		once(e, cb) {
			ee.once(e, cb);
			return this;
		},
		off(e, cb) {
			ee.off(e, cb);
			return this;
		},
		emit(e) {
			ee.emit(e);
		},
	};
}

export async function transaction<T>(
	db: DatabaseConnection,
	callback: (trx: TransactionClient) => Promise<T> | T,
	options?: TransactionOptions,
): Promise<T> {
	// Nested (the caller passed a live trx) → a SAVEPOINT-backed managed savepoint.
	if (isTransactionClient(db)) {
		return db.transaction(callback, options);
	}

	// Pinned interactive transaction (napi-backed): db.transaction() acquires ONE
	// connection and issues BEGIN on it; the managed form commits on success /
	// rolls back on throw, every statement on that same connection. This is the
	// CORRECT path. The BEGIN/COMMIT-over-the-pool fallback below is broken on a
	// pool (each db.execute() picks a different connection, so BEGIN/COMMIT and
	// the statements scatter — no atomicity); it's kept only for minimal
	// single-connection connections that lack db.transaction().
	if (typeof db.transaction === "function") {
		return db.transaction(callback, options);
	}

	await db.execute("BEGIN", []);

	const commitHooks: AfterHook[] = [];
	const rollbackHooks: AfterHook[] = [];
	const evt = makeTrxEvents();

	let completed = false;
	const assertOpen = (): void => {
		if (completed) throw transactionFinished();
	};
	const settledWithoutCommit = async (): Promise<void> => {
		completed = true;
		evt.emit("rollback");
		await runAfterHooks(rollbackHooks);
	};
	const dialect = db.dialect ?? getAtlasDialect();
	const base = {
		dialect,
		async execute(
			sql: string,
			params?: unknown[],
			meta?: QueryMeta,
		): Promise<{ rowsAffected: number; lastInsertId?: number }> {
			assertOpen();
			return db.execute(sql, params, meta);
		},
		async query<T = Record<string, unknown>>(
			sql: string,
			params?: unknown[],
			meta?: QueryMeta,
		): Promise<T[]> {
			assertOpen();
			return db.query<T>(sql, params, meta);
		},
		get isCompleted(): boolean {
			return completed;
		},
		async commit() {
			assertOpen();
			try {
				await db.execute("COMMIT", []);
			} catch (err) {
				// A COMMIT refused by a deferred constraint leaves the
				// transaction open on SQLite: end it, it is not committed.
				try {
					await db.execute("ROLLBACK", []);
				} catch {
					/* best-effort: PostgreSQL already ended it */
				}
				await settledWithoutCommit();
				throw err;
			}
			completed = true;
			evt.emit("commit"); // synchronous EventEmitter notification
			await runAfterHooks(commitHooks);
		},
		async rollback() {
			assertOpen();
			try {
				await db.execute("ROLLBACK", []);
			} finally {
				await settledWithoutCommit();
			}
		},
		after(event: "commit" | "rollback", cb: AfterHook) {
			(event === "commit" ? commitHooks : rollbackHooks).push(cb);
		},
		on: evt.on,
		once: evt.once,
		off: evt.off,
		isNested: false,
		[TRANSACTION_BRAND]: true as const,
	};
	const trx: TransactionClient = Object.assign(
		base,
		makeTransactionQueryBuilders(base, dialect),
		{ transaction: makeNestedTransactionFn(() => trx) },
	);

	return runManaged(trx, callback);
}
