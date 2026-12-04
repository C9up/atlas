/**
 * ream's `DeliveryGuard` on a PostgreSQL table: one row per subscriber and
 * event, leased while the subscriber runs, then marked done. Every instance
 * of the app sees the same rows, so a subscriber is never served twice for one
 * event, and a lease left by an instance that died is taken over once it has
 * expired.
 *
 * Kept in the database rather than in Redis: the outbox rows already live
 * there, and a guard that answers from somewhere else can lose its memory
 * while the rows keep theirs. Every time is the database's `now()`.
 *
 * A subscriber that writes to this database can have its done mark written
 * in its own transaction (`delivery.markDone(trx)`, ream's
 * `TransactionalDeliveryGuard`): the mark then commits or rolls back with the
 * subscriber's changes, and a crash between the two cannot run it twice.
 *
 * No Lucid counterpart: Lucid has no delivery guard.
 */

import type { DatabaseConnection } from "../BaseRepository.js";
import type { TransactionClient } from "../Transaction.js";
import { TRANSACTION_BRAND } from "../utils/transactionBrand.js";
import type { DeliveryClaim, DeliveryMark } from "./ports.js";
import { assertPostgres, delayMs, nowPlus, quotedTable } from "./sql.js";

export interface PostgresDeliveryGuardOptions {
	readonly connection: DatabaseConnection;
	/** Default `event_deliveries`. */
	readonly tableName?: string;
}

const LABEL = "PostgresDeliveryGuard";

export class PostgresDeliveryGuard {
	readonly #connection: DatabaseConnection;
	readonly #table: string;

	constructor(options: PostgresDeliveryGuardOptions) {
		assertPostgres(options.connection, LABEL);
		this.#connection = options.connection;
		this.#table = quotedTable(options.tableName ?? "event_deliveries", LABEL);
	}

	/**
	 * Lease the key for `leaseMs`, in one statement: the insert takes a fresh
	 * key, the conflict branch takes over an expired lease, and nothing is
	 * written while a live lease or a done mark stands. A database error is
	 * thrown, never turned into `claimed`: ream then counts the subscriber as
	 * failed and retries it later.
	 */
	async claim(
		subscriber: string,
		eventId: string,
		leaseMs: number,
	): Promise<DeliveryClaim> {
		const table = this.#table;
		const rows = await this.#connection.query<{
			claimed: unknown;
			done: unknown;
		}>(
			`WITH taken AS (
				INSERT INTO ${table} AS d (subscriber, event_id, leased_until)
				VALUES ($1::varchar, $2::varchar, ${nowPlus("$3")})
				ON CONFLICT (subscriber, event_id) DO UPDATE
					SET leased_until = EXCLUDED.leased_until
					WHERE d.done_at IS NULL
						AND (d.leased_until IS NULL OR d.leased_until <= now())
				RETURNING 1
			)
			SELECT
				EXISTS (SELECT 1 FROM taken) AS claimed,
				EXISTS (
					SELECT 1 FROM ${table}
					WHERE subscriber = $1::varchar AND event_id = $2::varchar
						AND done_at IS NOT NULL
				) AS done`,
			[subscriber, eventId, delayMs(leaseMs, `${LABEL}.claim: leaseMs`)],
		);
		const row = rows[0];
		if (row?.claimed === true) return "claimed";
		if (row?.done === true) return "done";
		return "busy";
	}

	/** The subscriber succeeded: every later claim of the key answers `done`. */
	async commit(subscriber: string, eventId: string): Promise<void> {
		await this.#connection.execute(
			`INSERT INTO ${this.#table} AS d (subscriber, event_id, done_at)
			VALUES ($1::varchar, $2::varchar, now())
			ON CONFLICT (subscriber, event_id) DO UPDATE
				SET done_at = now(), leased_until = NULL`,
			[subscriber, eventId],
		);
	}

	/** Whether `value` is an open atlas transaction on PostgreSQL. */
	isTransaction(value: unknown): value is TransactionClient {
		return (
			typeof value === "object" &&
			value !== null &&
			TRANSACTION_BRAND in value &&
			"isCompleted" in value &&
			value.isCompleted === false &&
			"dialect" in value &&
			value.dialect === "postgres"
		);
	}

	/**
	 * Mark the key done inside `tx`, unless it is already done. One statement:
	 * the row lock it takes makes a concurrent mark of the same key wait for
	 * this transaction, then re-read the row (READ COMMITTED), so after a lease
	 * ran out and two deliveries race, the second gets `done` once the first
	 * has committed, and rolls its own changes back.
	 */
	async commitIn(
		tx: TransactionClient,
		subscriber: string,
		eventId: string,
	): Promise<DeliveryMark> {
		const rows = await tx.query<{ marked: unknown }>(
			`INSERT INTO ${this.#table} AS d (subscriber, event_id, done_at)
			VALUES ($1::varchar, $2::varchar, now())
			ON CONFLICT (subscriber, event_id) DO UPDATE
				SET done_at = now(), leased_until = NULL
				WHERE d.done_at IS NULL
			RETURNING 1 AS marked`,
			[subscriber, eventId],
		);
		return rows.length > 0 ? "marked" : "done";
	}

	/** Whether the key's done mark is committed: one in an open transaction is not. */
	async isDone(subscriber: string, eventId: string): Promise<boolean> {
		const rows = await this.#connection.query<{ done: unknown }>(
			`SELECT EXISTS (
				SELECT 1 FROM ${this.#table}
				WHERE subscriber = $1::varchar AND event_id = $2::varchar
					AND done_at IS NOT NULL
			) AS done`,
			[subscriber, eventId],
		);
		return rows[0]?.done === true;
	}

	/** The subscriber failed: drop the lease so the retry can claim the key. */
	async release(subscriber: string, eventId: string): Promise<void> {
		await this.#connection.execute(
			`DELETE FROM ${this.#table}
			WHERE subscriber = $1::varchar AND event_id = $2::varchar AND done_at IS NULL`,
			[subscriber, eventId],
		);
	}

	/**
	 * Forget the keys done more than `olderThanMs` ago, and the leases expired
	 * as long ago (left by an instance that died on an event nobody retried).
	 * Returns how many rows went.
	 */
	async prune(olderThanMs: number): Promise<number> {
		const result = await this.#connection.execute(
			`DELETE FROM ${this.#table}
			WHERE (done_at IS NOT NULL AND done_at < ${nowPlus("-$1")})
				OR (done_at IS NULL AND leased_until < ${nowPlus("-$1")})`,
			[delayMs(olderThanMs, `${LABEL}.prune: olderThanMs`)],
		);
		return result.rowsAffected;
	}
}
