/**
 * ream's `OutboxStore` on a PostgreSQL table. An event is written by the
 * transaction that writes the change it describes; the fast path runs on the
 * transaction's `after('commit')`; the relay takes due rows with
 * `FOR UPDATE SKIP LOCKED`, so several instances share them without taking
 * one twice.
 *
 * Every time is the database's `now()`: the outbox hands delays, never dates,
 * so servers whose clocks drift apart still agree on when a row is due.
 *
 * No Lucid counterpart: Lucid has no outbox. The configuration helper follows
 * the shape of `@adonisjs/limiter`'s `stores.database({ tableName,
 * connectionName })`.
 */

import type { DatabaseConnection } from "../BaseRepository.js";
import type { TransactionClient } from "../Transaction.js";
import { TRANSACTION_BRAND } from "../utils/transactionBrand.js";
import {
	isOutboxEnvelope,
	type OutboxDeadLetter,
	type OutboxEnvelope,
	type OutboxRow,
} from "./ports.js";
import {
	assertPostgres,
	delayMs,
	nowPlus,
	quotedTable,
	rowLimit,
	toDate,
} from "./sql.js";

export interface PostgresOutboxStoreOptions {
	/** The connection the relay reads and updates rows on. */
	readonly connection: DatabaseConnection;
	/** Default `outbox`. */
	readonly tableName?: string;
	/**
	 * The tenant a recorded event belongs to, written in `tenant_id` (the
	 * table needs the column: `make:outbox-migration --tenant`). Read when the
	 * event is recorded, inside the request that records it.
	 */
	readonly tenant?: () => string | null | undefined;
}

/** A row as the driver returns it. */
interface StoredRow {
	readonly event_id: unknown;
	readonly envelope: unknown;
	readonly attempts: unknown;
	readonly available_at: unknown;
	readonly last_error: unknown;
	readonly buried_at?: unknown;
	readonly tenant_id?: unknown;
}

const LABEL = "PostgresOutboxStore";

export class PostgresOutboxStore {
	readonly #connection: DatabaseConnection;
	readonly #table: string;
	readonly #tenant: (() => string | null | undefined) | undefined;

	constructor(options: PostgresOutboxStoreOptions) {
		assertPostgres(options.connection, LABEL);
		this.#connection = options.connection;
		this.#table = quotedTable(options.tableName ?? "outbox", LABEL);
		this.#tenant = options.tenant;
	}

	/** Whether `value` is an atlas transaction still open on PostgreSQL. */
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
	 * Write the rows with the transaction: they exist only if it commits. An
	 * event id already waiting is left as it is: the id is the event's
	 * identity, and the delivery guard deduplicates on it anyway.
	 */
	async enqueue(
		tx: TransactionClient,
		rows: readonly { envelope: OutboxEnvelope; delayMs: number }[],
	): Promise<void> {
		if (rows.length === 0) return;
		const tenant = this.#tenant?.() ?? null;
		const withTenant = this.#tenant !== undefined;
		const params: unknown[] = [];
		const values = rows.map(({ envelope, delayMs: delay }) => {
			const at = params.length;
			params.push(
				envelope.eventId,
				envelope.type,
				JSON.stringify(envelope),
				delayMs(delay, `${LABEL}.enqueue: delayMs`),
			);
			const base = `$${at + 1}::varchar, $${at + 2}::varchar, $${at + 3}::jsonb, 0, ${nowPlus(`$${at + 4}`)}`;
			if (!withTenant) return `(${base})`;
			params.push(tenant);
			return `(${base}, $${at + 5}::varchar)`;
		});
		const columns = `event_id, type, envelope, attempts, available_at${withTenant ? ", tenant_id" : ""}`;
		await tx.execute(
			`INSERT INTO ${this.#table} (${columns}) VALUES ${values.join(", ")} ON CONFLICT (event_id) DO NOTHING`,
			params,
		);
	}

	/** Run `callback` once the root transaction has committed; never after a rollback. */
	afterCommit(tx: TransactionClient, callback: () => void): void {
		tx.after("commit", callback);
	}

	/**
	 * Take up to `limit` due rows and push them `leaseMs` ahead in the same
	 * statement. `SKIP LOCKED` hands a row being claimed by another instance to
	 * nobody else; the lease hands it back if the instance that took it dies.
	 */
	async claim(limit: number, leaseMs: number): Promise<OutboxRow[]> {
		const rows = await this.#connection.query<StoredRow>(
			`WITH due AS (
				SELECT event_id FROM ${this.#table}
				WHERE buried_at IS NULL AND available_at <= now()
				ORDER BY available_at
				LIMIT $1::integer
				FOR UPDATE SKIP LOCKED
			)
			UPDATE ${this.#table} AS row SET available_at = ${nowPlus("$2")}
			FROM due WHERE row.event_id = due.event_id
			RETURNING row.event_id, row.envelope, row.attempts, row.available_at, row.last_error`,
			[
				rowLimit(limit, `${LABEL}.claim: limit`),
				delayMs(leaseMs, `${LABEL}.claim: leaseMs`),
			],
		);
		const claimed: OutboxRow[] = [];
		for (const row of rows) {
			const parsed = await this.#parse(row);
			if (parsed !== undefined) claimed.push(parsed);
		}
		return claimed;
	}

	/** Every subscriber was served: the row goes. */
	async remove(eventId: string): Promise<void> {
		await this.#connection.execute(
			`DELETE FROM ${this.#table} WHERE event_id = $1::varchar`,
			[eventId],
		);
	}

	/** Try again `delayMs` from now. A buried row stays buried. */
	async reschedule(
		eventId: string,
		next: { delayMs: number; attempts: number; lastError?: string },
	): Promise<void> {
		await this.#connection.execute(
			`UPDATE ${this.#table}
			SET available_at = ${nowPlus("$2")}, attempts = $3::integer,
				last_error = COALESCE($4::text, last_error)
			WHERE event_id = $1::varchar AND buried_at IS NULL`,
			[
				eventId,
				delayMs(next.delayMs, `${LABEL}.reschedule: delayMs`),
				next.attempts,
				next.lastError ?? null,
			],
		);
	}

	/** Out of attempts: keep the row as a dead letter, never taken again on its own. */
	async bury(
		eventId: string,
		last: { attempts: number; lastError: string },
	): Promise<void> {
		await this.#connection.execute(
			`UPDATE ${this.#table}
			SET buried_at = now(), attempts = $2::integer, last_error = $3::text
			WHERE event_id = $1::varchar`,
			[eventId, last.attempts, last.lastError],
		);
	}

	/** The dead letters, oldest first. */
	async deadLetters(limit: number): Promise<OutboxDeadLetter[]> {
		const tenantColumn = this.#tenant === undefined ? "" : ", tenant_id";
		const rows = await this.#connection.query<StoredRow>(
			`SELECT event_id, envelope, attempts, available_at, last_error, buried_at${tenantColumn}
			FROM ${this.#table} WHERE buried_at IS NOT NULL
			ORDER BY buried_at, event_id LIMIT $1::integer`,
			[rowLimit(limit, `${LABEL}.deadLetters: limit`)],
		);
		const letters: OutboxDeadLetter[] = [];
		for (const row of rows) {
			if (!isOutboxEnvelope(row.envelope)) continue;
			letters.push({
				...rowFields(row, row.envelope),
				buriedAt: toDate(row.buried_at),
				...(typeof row.tenant_id === "string"
					? { tenantId: row.tenant_id }
					: {}),
			});
		}
		return letters;
	}

	/**
	 * Put a dead letter back in the queue, due now, with its attempts reset.
	 * Returns whether there was one to revive.
	 */
	async revive(eventId: string): Promise<boolean> {
		const result = await this.#connection.execute(
			`UPDATE ${this.#table}
			SET buried_at = NULL, attempts = 0, available_at = now()
			WHERE event_id = $1::varchar AND buried_at IS NOT NULL`,
			[eventId],
		);
		return result.rowsAffected > 0;
	}

	/**
	 * Delete the dead letters buried more than `olderThanMs` ago. Returns how
	 * many went.
	 */
	async purgeDeadLetters(olderThanMs: number): Promise<number> {
		const result = await this.#connection.execute(
			`DELETE FROM ${this.#table}
			WHERE buried_at IS NOT NULL AND buried_at < ${nowPlus("-$1")}`,
			[delayMs(olderThanMs, `${LABEL}.purgeDeadLetters: olderThanMs`)],
		);
		return result.rowsAffected;
	}

	/**
	 * A row whose envelope no longer has its shape (edited by hand) would fail
	 * on every round: it is buried at once, with the reason.
	 */
	async #parse(row: StoredRow): Promise<OutboxRow | undefined> {
		if (isOutboxEnvelope(row.envelope)) return rowFields(row, row.envelope);
		const eventId = String(row.event_id);
		await this.bury(eventId, {
			attempts: Number(row.attempts),
			lastError: "the stored envelope is not an event envelope",
		});
		process.stderr.write(
			`[atlas] Outbox row ${JSON.stringify(eventId)} has a malformed envelope: buried\n`,
		);
		return undefined;
	}
}

function rowFields(row: StoredRow, envelope: OutboxEnvelope): OutboxRow {
	return {
		envelope,
		attempts: Number(row.attempts),
		availableAt: toDate(row.available_at),
		...(typeof row.last_error === "string"
			? { lastError: row.last_error }
			: {}),
	};
}
