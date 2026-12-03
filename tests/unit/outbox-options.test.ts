/**
 * What the outbox store and the delivery guard refuse before any SQL runs.
 * Their behaviour on a database is in `tests/integration/outbox-pg.test.ts`.
 */
import { describe, expect, it } from "vitest";
import type { DatabaseConnection } from "../../src/BaseRepository.js";
import {
	outboxMigrationSource,
	PostgresDeliveryGuard,
	PostgresOutboxStore,
} from "../../src/outbox/index.js";
import { TRANSACTION_BRAND } from "../../src/utils/transactionBrand.js";

/** A connection that records statements and runs none. */
function connection(dialect: "postgres" | "sqlite" | "mysql") {
	const statements: string[] = [];
	const conn: DatabaseConnection = {
		dialect,
		async execute(sql) {
			statements.push(sql);
			return { rowsAffected: 0 };
		},
		async query(sql) {
			statements.push(sql);
			return [];
		},
	};
	return { conn, statements };
}

describe("outbox > options", () => {
	it("refuses a connection that is not PostgreSQL", () => {
		for (const dialect of ["sqlite", "mysql"] as const) {
			const { conn } = connection(dialect);
			expect(() => new PostgresOutboxStore({ connection: conn })).toThrow(
				expect.objectContaining({ code: "E_ATLAS_OUTBOX_UNSUPPORTED" }),
			);
			expect(() => new PostgresDeliveryGuard({ connection: conn })).toThrow(
				expect.objectContaining({ code: "E_ATLAS_OUTBOX_UNSUPPORTED" }),
			);
		}
	});

	it("refuses a table name that is not a plain identifier", () => {
		const { conn } = connection("postgres");
		for (const tableName of [
			'outbox"; DROP TABLE users; --',
			"public.outbox",
			"",
			"1outbox",
			"a".repeat(64),
		]) {
			expect(
				() => new PostgresOutboxStore({ connection: conn, tableName }),
			).toThrow(
				expect.objectContaining({ code: "E_ATLAS_OUTBOX_INVALID_OPTION" }),
			);
			expect(
				() => new PostgresDeliveryGuard({ connection: conn, tableName }),
			).toThrow(
				expect.objectContaining({ code: "E_ATLAS_OUTBOX_INVALID_OPTION" }),
			);
			expect(() => outboxMigrationSource({ outboxTable: tableName })).toThrow(
				expect.objectContaining({ code: "E_ATLAS_OUTBOX_INVALID_OPTION" }),
			);
		}
	});

	it("refuses a bad delay or limit without running a statement", async () => {
		const { conn, statements } = connection("postgres");
		const store = new PostgresOutboxStore({ connection: conn });
		const guard = new PostgresDeliveryGuard({ connection: conn });
		const invalid = { code: "E_ATLAS_OUTBOX_INVALID_OPTION" };

		await expect(store.claim(0, 1_000)).rejects.toMatchObject(invalid);
		await expect(store.claim(1.5, 1_000)).rejects.toMatchObject(invalid);
		await expect(store.claim(10, -1)).rejects.toMatchObject(invalid);
		await expect(store.claim(10, Number.NaN)).rejects.toMatchObject(invalid);
		await expect(
			store.reschedule("e1", {
				delayMs: Number.POSITIVE_INFINITY,
				attempts: 1,
			}),
		).rejects.toMatchObject(invalid);
		await expect(store.deadLetters(20_000)).rejects.toMatchObject(invalid);
		await expect(guard.claim("audit", "e1", -5)).rejects.toMatchObject(invalid);
		await expect(guard.prune(Number.NaN)).rejects.toMatchObject(invalid);
		expect(statements).toEqual([]);
	});

	it("accepts only an open PostgreSQL transaction", () => {
		const { conn } = connection("postgres");
		const store = new PostgresOutboxStore({ connection: conn });
		const open = {
			[TRANSACTION_BRAND]: true,
			isCompleted: false,
			dialect: "postgres",
		};

		expect(store.isTransaction(open)).toBe(true);
		expect(store.isTransaction({ ...open, isCompleted: true })).toBe(false);
		expect(store.isTransaction({ ...open, dialect: "sqlite" })).toBe(false);
		expect(store.isTransaction(conn)).toBe(false);
		expect(store.isTransaction(undefined)).toBe(false);
		expect(
			store.isTransaction({ isCompleted: false, dialect: "postgres" }),
		).toBe(false);
	});
});
