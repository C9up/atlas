/**
 * On PostgreSQL a statement that fails inside a transaction aborts it, even
 * when the code catches the error and goes on. The server then answers COMMIT
 * with a ROLLBACK and no error. Before the fix atlas took that for a commit:
 * commit() resolved and the after('commit') hooks ran (an "order confirmed"
 * mail for an order that was never written). Lucid and knex do the same; the
 * maintainer chose to do better: atlas rolls back, raises
 * E_ATLAS_TRANSACTION_ABORTED and runs the after('rollback') hooks.
 */
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import {
	type AsyncDatabaseConnection,
	createNapiConnection,
} from "../../src/adapters/NapiDbAdapter.js";
import { setAtlasDialect } from "../../src/query/native.js";
import type { TransactionClient } from "../../src/Transaction.js";

const url = process.env.ATLAS_TEST_PG_URL ?? "";

function managed<T>(
	conn: AsyncDatabaseConnection,
	callback: (trx: TransactionClient) => Promise<T>,
): Promise<T> {
	if (!conn.transaction) throw new Error("connection lacks transaction()");
	return conn.transaction(callback);
}

(url ? describe : describe.skip)(
	"commit of an aborted transaction postgres",
	() => {
		let c: AsyncDatabaseConnection;

		const ids = async (): Promise<number[]> => {
			const rows = await c.query<{ id: number }>(
				"SELECT id FROM ab_t ORDER BY id",
				[],
			);
			return rows.map((r) => Number(r.id));
		};

		beforeAll(async () => {
			setAtlasDialect("postgres");
			c = await createNapiConnection(url, 1, 1);
			await c.execute("DROP TABLE IF EXISTS ab_t");
			await c.execute("CREATE TABLE ab_t (id INTEGER PRIMARY KEY)");
		});
		afterAll(async () => {
			await c?.execute("DROP TABLE IF EXISTS ab_t");
			await c?.close();
		});
		beforeEach(async () => {
			await c.execute("DELETE FROM ab_t", []);
		});

		it("rejects and runs the rollback hooks instead of the commit hooks", async () => {
			const seen: string[] = [];
			await expect(
				managed(c, async (trx) => {
					trx.after("commit", () => {
						seen.push("after-commit");
					});
					trx.after("rollback", () => {
						seen.push("after-rollback");
					});
					await trx.execute("INSERT INTO ab_t (id) VALUES ($1)", [300]);
					// Duplicate key, caught: the transaction is aborted all the same.
					await trx
						.execute("INSERT INTO ab_t (id) VALUES ($1)", [300])
						.catch(() => {});
					return "ok";
				}),
			).rejects.toMatchObject({ code: "E_ATLAS_TRANSACTION_ABORTED" });
			expect(seen).toEqual(["after-rollback"]);
			expect(await ids()).toEqual([]);
		});

		it("does the same for a manual commit, and frees the connection", async () => {
			if (!c.transaction) throw new Error("connection lacks transaction()");
			const trx = await c.transaction();
			const seen: string[] = [];
			trx.on("rollback", () => {
				seen.push("event-rollback");
			});
			await trx.execute("INSERT INTO ab_t (id) VALUES (1)", []);
			await expect(trx.query("SELECT * FROM ab_missing", [])).rejects.toThrow();
			await expect(trx.commit()).rejects.toMatchObject({
				code: "E_ATLAS_TRANSACTION_ABORTED",
			});
			expect(seen).toEqual(["event-rollback"]);
			expect(trx.isCompleted).toBe(true);
			// The only pooled connection is back and usable.
			await c.execute("INSERT INTO ab_t (id) VALUES (2)", []);
			expect(await ids()).toEqual([2]);
		});

		it("commits when a savepoint undid the failure", async () => {
			await managed(c, async (trx) => {
				await trx.execute("INSERT INTO ab_t (id) VALUES (10)", []);
				await trx
					.transaction(async (sp) => {
						await sp.execute("INSERT INTO ab_t (id) VALUES (10)", []);
					})
					.catch(() => {});
				await trx.execute("INSERT INTO ab_t (id) VALUES (11)", []);
			});
			expect(await ids()).toEqual([10, 11]);
		});

		it("does not count a parameter that could not be sent as a failure", async () => {
			await managed(c, async (trx) => {
				await trx.execute("INSERT INTO ab_t (id) VALUES (20)", []);
				// Refused by atlas before it reaches the server.
				await trx
					.execute("INSERT INTO ab_t (id) VALUES ($1)", ["not a number"])
					.catch(() => {});
			});
			expect(await ids()).toEqual([20]);
		});
	},
);
