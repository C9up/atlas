/**
 * Sibling nested transactions started at once on one parent run one after the
 * other, as knex chains them (`outerTx._lastChild`). Before the fix both
 * SAVEPOINTs opened at once on the same connection: the first one's
 * ROLLBACK TO also destroyed the second (savepoints are a stack), whose work
 * was lost and whose RELEASE failed with "no such savepoint".
 */
import {
	afterAll,
	afterEach,
	beforeAll,
	beforeEach,
	describe,
	expect,
	it,
} from "vitest";
import {
	type AsyncDatabaseConnection,
	createNapiConnection,
} from "../../src/adapters/NapiDbAdapter.js";
import { setAtlasDialect } from "../../src/query/native.js";
import type { TransactionClient } from "../../src/Transaction.js";

let open: TransactionClient | undefined;

async function begin(
	conn: AsyncDatabaseConnection,
): Promise<TransactionClient> {
	if (!conn.transaction) throw new Error("connection lacks transaction()");
	open = await conn.transaction();
	return open;
}

function suite(
	label: string,
	url: string,
	dialect: "sqlite" | "postgres" | "mysql",
) {
	(url ? describe : describe.skip)(
		`sibling nested transactions ${label}`,
		() => {
			let c: AsyncDatabaseConnection;

			const ids = async (): Promise<number[]> => {
				const rows = await c.query<{ id: number }>(
					"SELECT id FROM sib_t ORDER BY id",
					[],
				);
				return rows.map((r) => Number(r.id));
			};

			beforeAll(async () => {
				setAtlasDialect(dialect);
				c = await createNapiConnection(url, 1, 2);
				await c.execute("DROP TABLE IF EXISTS sib_t");
				await c.execute("CREATE TABLE sib_t (id INTEGER PRIMARY KEY)");
			});
			afterAll(async () => {
				await c?.execute("DROP TABLE IF EXISTS sib_t");
				await c?.close();
			});
			beforeEach(async () => {
				await c.execute("DELETE FROM sib_t", []);
			});
			afterEach(async () => {
				if (open && !open.isCompleted) await open.rollback();
				open = undefined;
			});

			it("keeps the second sibling's work when the first one throws", async () => {
				const trx = await begin(c);
				const results = await Promise.allSettled([
					trx.transaction(async (a) => {
						await a.execute("INSERT INTO sib_t (id) VALUES (1)", []);
						throw new Error("a");
					}),
					trx.transaction(async (b) => {
						await b.execute("INSERT INTO sib_t (id) VALUES (2)", []);
						return "b";
					}),
				]);
				expect(results.map((r) => r.status)).toEqual(["rejected", "fulfilled"]);
				await trx.commit();
				expect(await ids()).toEqual([2]);
			});

			it("opens the next sibling only once a manual one settled", async () => {
				const trx = await begin(c);
				const first = await trx.transaction();
				let secondOpened = false;
				const second = trx.transaction().then((sp) => {
					secondOpened = true;
					return sp;
				});
				await first.execute("INSERT INTO sib_t (id) VALUES (3)", []);
				await new Promise((resolve) => setTimeout(resolve, 20));
				expect(secondOpened).toBe(false);
				await first.rollback();
				const sp = await second;
				await sp.execute("INSERT INTO sib_t (id) VALUES (4)", []);
				await sp.commit();
				await trx.commit();
				expect(await ids()).toEqual([4]);
			});
		},
	);
}

suite("sqlite", "sqlite::memory:", "sqlite");
suite("postgres", process.env.ATLAS_TEST_PG_URL ?? "", "postgres");
suite("mysql", process.env.ATLAS_TEST_MYSQL_URL ?? "", "mysql");
