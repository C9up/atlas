/**
 * A managed transaction whose callback commits or rolls back by itself returns
 * the callback's value (Lucid: `!transaction.isCompleted && commit()`). Before
 * the fix the managed form always committed after the callback: the root call
 * rejected with E_ATLAS_TRANSACTION_FINISHED although its data was committed,
 * and a nested one sent a second RELEASE SAVEPOINT that the server refused,
 * which on PostgreSQL aborted the whole outer transaction.
 */
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import {
	type AsyncDatabaseConnection,
	createNapiConnection,
} from "../../src/adapters/NapiDbAdapter.js";
import { setAtlasDialect } from "../../src/query/native.js";
import type { TransactionClient } from "../../src/Transaction.js";

function managed<T>(
	conn: AsyncDatabaseConnection,
	callback: (trx: TransactionClient) => Promise<T>,
): Promise<T> {
	if (!conn.transaction) throw new Error("connection lacks transaction()");
	return conn.transaction(callback);
}

function suite(
	label: string,
	url: string,
	dialect: "sqlite" | "postgres" | "mysql",
) {
	(url ? describe : describe.skip)(
		`managed transaction settled by its callback ${label}`,
		() => {
			let c: AsyncDatabaseConnection;

			const ids = async (): Promise<number[]> => {
				const rows = await c.query<{ id: number }>(
					"SELECT id FROM ss_t ORDER BY id",
					[],
				);
				return rows.map((r) => Number(r.id));
			};

			beforeAll(async () => {
				setAtlasDialect(dialect);
				c = await createNapiConnection(url, 1, 2);
				await c.execute("DROP TABLE IF EXISTS ss_t");
				await c.execute("CREATE TABLE ss_t (id INTEGER PRIMARY KEY)");
			});
			afterAll(async () => {
				await c?.execute("DROP TABLE IF EXISTS ss_t");
				await c?.close();
			});
			beforeEach(async () => {
				await c.execute("DELETE FROM ss_t", []);
			});

			it("returns the value when the root callback commits itself", async () => {
				const out = await managed(c, async (trx) => {
					await trx.execute("INSERT INTO ss_t (id) VALUES (10)", []);
					await trx.commit();
					return "ok";
				});
				expect(out).toBe("ok");
				expect(await ids()).toEqual([10]);
			});

			it("returns the value when the root callback rolls back itself", async () => {
				const out = await managed(c, async (trx) => {
					await trx.execute("INSERT INTO ss_t (id) VALUES (11)", []);
					await trx.rollback();
					return "given up";
				});
				expect(out).toBe("given up");
				expect(await ids()).toEqual([]);
			});

			it("keeps the outer work when a nested callback commits itself", async () => {
				const out = await managed(c, async (trx) => {
					await trx.execute("INSERT INTO ss_t (id) VALUES (20)", []);
					const inner = await trx.transaction(async (sp) => {
						await sp.execute("INSERT INTO ss_t (id) VALUES (21)", []);
						await sp.commit();
						return "inner";
					});
					await trx.execute("INSERT INTO ss_t (id) VALUES (22)", []);
					return inner;
				});
				expect(out).toBe("inner");
				expect(await ids()).toEqual([20, 21, 22]);
			});

			it("keeps the outer work when a nested callback rolls back itself", async () => {
				await managed(c, async (trx) => {
					await trx.execute("INSERT INTO ss_t (id) VALUES (30)", []);
					await trx.transaction(async (sp) => {
						await sp.execute("INSERT INTO ss_t (id) VALUES (31)", []);
						await sp.rollback();
					});
					await trx.execute("INSERT INTO ss_t (id) VALUES (32)", []);
				});
				expect(await ids()).toEqual([30, 32]);
			});

			it("still rolls back and rethrows when the callback throws", async () => {
				await expect(
					managed(c, async (trx) => {
						await trx.execute("INSERT INTO ss_t (id) VALUES (40)", []);
						throw new Error("boom");
					}),
				).rejects.toThrow("boom");
				expect(await ids()).toEqual([]);
			});
		},
	);
}

suite("sqlite", "sqlite::memory:", "sqlite");
suite("postgres", process.env.ATLAS_TEST_PG_URL ?? "", "postgres");
suite("mysql", process.env.ATLAS_TEST_MYSQL_URL ?? "", "mysql");
