/**
 * Every Lucid isolation level opens a transaction that really runs at that
 * level, on a real server. Before the fix atlas sent `SET TRANSACTION
 * ISOLATION LEVEL` after `BEGIN`: MySQL refuses that inside an open
 * transaction (error 1568), so every isolationLevel failed there. knex sends
 * it before `BEGIN` on MySQL and as `BEGIN ISOLATION LEVEL` on PostgreSQL.
 */
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
	type AsyncDatabaseConnection,
	createNapiConnection,
	type IsolationLevel,
} from "../../src/adapters/NapiDbAdapter.js";
import { setAtlasDialect } from "../../src/query/native.js";

const LEVELS: IsolationLevel[] = [
	"read uncommitted",
	"read committed",
	"repeatable read",
	"serializable",
];

function suite(label: string, url: string, dialect: "postgres" | "mysql") {
	// The level the open transaction runs at, lower-cased ("READ COMMITTED" on
	// MySQL). On MySQL, @@transaction_isolation is the session's value: a
	// level set for the next transaction only does not show there.
	const levelSql =
		dialect === "postgres"
			? "SELECT current_setting('transaction_isolation') AS level"
			: "SELECT ISOLATION_LEVEL AS level FROM performance_schema.events_transactions_current WHERE THREAD_ID = PS_CURRENT_THREAD_ID()";
	const read = async (
		run: (sql: string) => Promise<{ level: string }[]>,
	): Promise<string> => {
		const [row] = await run(levelSql);
		if (row === undefined) throw new Error("no isolation level row");
		return row.level.toLowerCase();
	};

	(url ? describe : describe.skip)(
		`transaction isolationLevel ${label}`,
		() => {
			let c: AsyncDatabaseConnection;

			beforeAll(async () => {
				setAtlasDialect(dialect);
				// One connection: the next transaction reuses the same one, which
				// is how a level leaking past its transaction would show.
				c = await createNapiConnection(url, 1, 1);
			});
			afterAll(async () => {
				await c?.close();
			});

			for (const level of LEVELS) {
				it(`runs the transaction at ${level}`, async () => {
					if (!c.transaction) throw new Error("connection lacks transaction()");
					const inside = await c.transaction(
						(trx) => read((sql) => trx.query<{ level: string }>(sql, [])),
						{ isolationLevel: level },
					);
					expect(inside).toBe(level);
				});
			}

			it("does not leave the level on the pooled connection", async () => {
				if (!c.transaction) throw new Error("connection lacks transaction()");
				const plainLevel = (): Promise<string> => {
					if (!c.transaction) throw new Error("connection lacks transaction()");
					return c.transaction((trx) =>
						read((sql) => trx.query<{ level: string }>(sql, [])),
					);
				};
				const before = await plainLevel();
				const level =
					before === "serializable" ? "read committed" : "serializable";
				await c.transaction(async () => {}, { isolationLevel: level });
				expect(await plainLevel()).toBe(before);
			});
		},
	);
}

suite("postgres", process.env.ATLAS_TEST_PG_URL ?? "", "postgres");
suite("mysql", process.env.ATLAS_TEST_MYSQL_URL ?? "", "mysql");
