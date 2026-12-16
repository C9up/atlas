/**
 * Pins a named deviation from Lucid, kept by decision (bug 107): a nested
 * transaction's after('commit') hooks wait for the root commit and are
 * dropped when the root rolls back. Lucid runs them at the savepoint's
 * RELEASE, so they would claim "committed" for data a later outer rollback
 * undoes. The nested client's own 'commit' event still fires at RELEASE.
 */
import { afterAll, beforeAll, describe, expect, it } from "vitest";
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
	(url ? describe : describe.skip)(`nested after hooks ${label}`, () => {
		let c: AsyncDatabaseConnection;

		beforeAll(async () => {
			setAtlasDialect(dialect);
			c = await createNapiConnection(url, 1, 2);
		});
		afterAll(async () => {
			await c?.close();
		});

		it("runs a nested commit hook only after the root commits", async () => {
			const seen: string[] = [];
			await managed(c, async (trx) => {
				await trx.transaction(async (sp) => {
					sp.on("commit", () => {
						seen.push("inner-commit-event");
					});
					sp.after("commit", () => {
						seen.push("inner-commit");
					});
				});
				seen.push("before-root");
			});
			expect(seen).toEqual([
				"inner-commit-event",
				"before-root",
				"inner-commit",
			]);
		});

		it("drops a nested commit hook when the root rolls back", async () => {
			const seen: string[] = [];
			await expect(
				managed(c, async (trx) => {
					trx.after("rollback", () => {
						seen.push("outer-rollback");
					});
					await trx.transaction(async (sp) => {
						sp.after("commit", () => {
							seen.push("inner-commit");
						});
						sp.after("rollback", () => {
							seen.push("inner-rollback");
						});
					});
					seen.push("before-root");
					throw new Error("outer");
				}),
			).rejects.toThrow("outer");
			expect(seen).toEqual(["before-root", "outer-rollback", "inner-rollback"]);
		});
	});
}

suite("sqlite", "sqlite::memory:", "sqlite");
suite("postgres", process.env.ATLAS_TEST_PG_URL ?? "", "postgres");
suite("mysql", process.env.ATLAS_TEST_MYSQL_URL ?? "", "mysql");
