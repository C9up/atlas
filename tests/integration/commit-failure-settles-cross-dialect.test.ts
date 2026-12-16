/**
 * A COMMIT (or a savepoint's RELEASE) that the server refuses ends the
 * transaction without committing it: the client is completed, emits
 * 'rollback' (Lucid, so models drop it), runs its after('rollback') hooks
 * (named deviation: Lucid never runs them there) and rethrows. Before the fix
 * nothing of that happened: isCompleted stayed false and a model stayed bound
 * to the dead transaction, so its next save failed.
 *
 * A deferred foreign key makes COMMIT itself fail (SQLite and PostgreSQL;
 * MySQL has no deferred constraints).
 */
import "reflect-metadata";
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
import { BaseModel, Column, PrimaryKey } from "../../src/index.js";
import { setAtlasDialect } from "../../src/query/native.js";
import { clearDb, setDb } from "../../src/services/db.js";
import type { TransactionClient } from "../../src/Transaction.js";

class CfWidget extends BaseModel {
	static override table = "cf_widgets";
	@PrimaryKey() declare id: number;
	@Column() declare name: string;
}

let open: TransactionClient | undefined;

async function begin(
	conn: AsyncDatabaseConnection,
): Promise<TransactionClient> {
	if (!conn.transaction) throw new Error("connection lacks transaction()");
	open = await conn.transaction();
	return open;
}

function watch(trx: TransactionClient): string[] {
	const seen: string[] = [];
	trx.on("commit", () => {
		seen.push("event-commit");
	});
	trx.on("rollback", () => {
		seen.push("event-rollback");
	});
	trx.after("commit", () => {
		seen.push("after-commit");
	});
	trx.after("rollback", () => {
		seen.push("after-rollback");
	});
	return seen;
}

function suite(label: string, url: string, dialect: "sqlite" | "postgres") {
	(url ? describe : describe.skip)(
		`commit failure settles the transaction ${label}`,
		() => {
			let c: AsyncDatabaseConnection;

			const count = async (table: string): Promise<number> => {
				const [row] = await c.query<{ n: number }>(
					`SELECT COUNT(*) AS n FROM ${table}`,
					[],
				);
				return Number(row?.n);
			};

			beforeAll(async () => {
				setAtlasDialect(dialect);
				c = await createNapiConnection(url, 1, 1);
				await c.execute("DROP TABLE IF EXISTS cf_child");
				await c.execute("DROP TABLE IF EXISTS cf_parent");
				await c.execute("DROP TABLE IF EXISTS cf_widgets");
				await c.execute("CREATE TABLE cf_parent (id INTEGER PRIMARY KEY)");
				await c.execute(
					"CREATE TABLE cf_child (id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES cf_parent (id) DEFERRABLE INITIALLY DEFERRED)",
				);
				await c.execute(
					"CREATE TABLE cf_widgets (id INTEGER PRIMARY KEY, name VARCHAR(50))",
				);
				setDb(c);
			});
			afterAll(async () => {
				clearDb(c);
				await c?.execute("DROP TABLE IF EXISTS cf_child");
				await c?.execute("DROP TABLE IF EXISTS cf_parent");
				await c?.execute("DROP TABLE IF EXISTS cf_widgets");
				await c?.close();
			});
			beforeEach(async () => {
				await c.execute("DELETE FROM cf_child", []);
				await c.execute("DELETE FROM cf_widgets", []);
			});
			afterEach(async () => {
				if (open && !open.isCompleted) await open.rollback();
				open = undefined;
			});

			it("ends as rolled back when COMMIT is refused", async () => {
				const trx = await begin(c);
				const seen = watch(trx);
				const w = new CfWidget();
				w.id = 1;
				w.name = "a";
				w.useTransaction(trx);
				await w.save();
				await trx.execute(
					"INSERT INTO cf_child (id, parent_id) VALUES (1, 999)",
					[],
				);
				await expect(trx.commit()).rejects.toThrow();
				expect(seen).toEqual(["event-rollback", "after-rollback"]);
				expect(trx.isCompleted).toBe(true);
				expect(w.$trx).toBeUndefined();
				await expect(trx.rollback()).rejects.toMatchObject({
					code: "E_ATLAS_TRANSACTION_FINISHED",
				});
				// Nothing was kept.
				expect(await count("cf_widgets")).toBe(0);
				expect(await count("cf_child")).toBe(0);
			});

			it("rejects a managed transaction whose COMMIT is refused", async () => {
				const seen: string[] = [];
				if (!c.transaction) throw new Error("connection lacks transaction()");
				await expect(
					c.transaction(async (trx) => {
						trx.after("rollback", () => {
							seen.push("after-rollback");
						});
						await trx.execute(
							"INSERT INTO cf_child (id, parent_id) VALUES (2, 999)",
							[],
						);
					}),
				).rejects.toThrow();
				expect(seen).toEqual(["after-rollback"]);
				expect(await count("cf_child")).toBe(0);
			});
		},
	);
}

suite("sqlite", "sqlite::memory:", "sqlite");
suite("postgres", process.env.ATLAS_TEST_PG_URL ?? "", "postgres");

(process.env.ATLAS_TEST_PG_URL ? describe : describe.skip)(
	"savepoint RELEASE failure settles the savepoint postgres",
	() => {
		let c: AsyncDatabaseConnection;

		beforeAll(async () => {
			setAtlasDialect("postgres");
			c = await createNapiConnection(process.env.ATLAS_TEST_PG_URL ?? "", 1, 1);
			await c.execute("DROP TABLE IF EXISTS cf_sp");
			await c.execute("CREATE TABLE cf_sp (id INTEGER PRIMARY KEY)");
		});
		afterAll(async () => {
			await c?.execute("DROP TABLE IF EXISTS cf_sp");
			await c?.close();
		});
		afterEach(async () => {
			if (open && !open.isCompleted) await open.rollback();
			open = undefined;
		});

		it("rolls the savepoint back and keeps the outer transaction usable", async () => {
			const trx = await begin(c);
			await trx.execute("INSERT INTO cf_sp (id) VALUES (1)", []);
			const sp = await trx.transaction();
			const seen = watch(sp);
			await sp.execute("INSERT INTO cf_sp (id) VALUES (2)", []);
			// A failed statement the code catches aborts the PostgreSQL
			// transaction: the RELEASE that follows is refused.
			await expect(
				sp.execute("SELECT * FROM cf_missing", []),
			).rejects.toThrow();
			await expect(sp.commit()).rejects.toThrow();
			expect(seen).toEqual(["event-rollback", "after-rollback"]);
			expect(sp.isCompleted).toBe(true);
			// The savepoint was undone, the outer transaction goes on.
			await trx.execute("INSERT INTO cf_sp (id) VALUES (3)", []);
			await trx.commit();
			const rows = await c.query<{ id: number }>(
				"SELECT id FROM cf_sp ORDER BY id",
				[],
			);
			expect(rows.map((r) => Number(r.id))).toEqual([1, 3]);
		});
	},
);
