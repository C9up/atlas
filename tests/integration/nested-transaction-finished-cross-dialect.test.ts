/**
 * A nested (SAVEPOINT) transaction refuses every statement once it committed
 * or rolled back, or once its parent did (knex `completedError`, which Lucid
 * goes through). Before the fix its `execute`/`query` were the parent's own,
 * so a statement sent after `sp.rollback()` or `sp.commit()` landed silently
 * in the parent and was committed with it, and a model bound to the savepoint
 * kept writing through it until the root settled.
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

class NfWidget extends BaseModel {
	static override table = "nf_widgets";
	@PrimaryKey() declare id: number;
	@Column() declare name: string;
}

// The root a test opened, rolled back after it if the test failed half way,
// so a failure does not leave a pinned connection behind for the next test.
let open: TransactionClient | undefined;

async function begin(
	conn: AsyncDatabaseConnection,
): Promise<TransactionClient> {
	if (!conn.transaction) throw new Error("connection lacks transaction()");
	open = await conn.transaction();
	return open;
}

const FINISHED = { code: "E_ATLAS_TRANSACTION_FINISHED" };

function suite(
	label: string,
	url: string,
	dialect: "sqlite" | "postgres" | "mysql",
) {
	(url ? describe : describe.skip)(
		`nested transaction finished ${label}`,
		() => {
			let c: AsyncDatabaseConnection;

			const ids = async (): Promise<number[]> => {
				const rows = await c.query<{ id: number }>(
					"SELECT id FROM nf_widgets ORDER BY id",
					[],
				);
				return rows.map((r) => Number(r.id));
			};

			beforeAll(async () => {
				setAtlasDialect(dialect);
				c = await createNapiConnection(url, 1, 2);
				await c.execute("DROP TABLE IF EXISTS nf_widgets");
				await c.execute(
					"CREATE TABLE nf_widgets (id INTEGER PRIMARY KEY, name VARCHAR(50))",
				);
				setDb(c);
			});
			afterAll(async () => {
				clearDb(c);
				await c?.execute("DROP TABLE IF EXISTS nf_widgets");
				await c?.close();
			});
			beforeEach(async () => {
				await c.execute("DELETE FROM nf_widgets", []);
			});
			afterEach(async () => {
				if (open && !open.isCompleted) await open.rollback();
				open = undefined;
			});

			it("refuses a statement after the savepoint rolled back", async () => {
				const trx = await begin(c);
				const sp = await trx.transaction();
				await sp.execute("INSERT INTO nf_widgets (id) VALUES (1)", []);
				await sp.rollback();
				await expect(
					sp.execute("INSERT INTO nf_widgets (id) VALUES (2)", []),
				).rejects.toMatchObject(FINISHED);
				await expect(sp.query("SELECT 1", [])).rejects.toMatchObject(FINISHED);
				await trx.commit();
				expect(await ids()).toEqual([]);
			});

			it("refuses a statement after the savepoint committed", async () => {
				const trx = await begin(c);
				const sp = await trx.transaction();
				await sp.execute("INSERT INTO nf_widgets (id) VALUES (1)", []);
				await sp.commit();
				await expect(
					sp.execute("INSERT INTO nf_widgets (id) VALUES (2)", []),
				).rejects.toMatchObject(FINISHED);
				await expect(sp.transaction()).rejects.toMatchObject(FINISHED);
				await expect(sp.commit()).rejects.toMatchObject(FINISHED);
				await expect(sp.rollback()).rejects.toMatchObject(FINISHED);
				await trx.commit();
				expect(await ids()).toEqual([1]);
			});

			it("is finished once its parent is", async () => {
				const trx = await begin(c);
				const sp = await trx.transaction();
				await trx.rollback();
				expect(sp.isCompleted).toBe(true);
				await expect(
					sp.execute("INSERT INTO nf_widgets (id) VALUES (3)", []),
				).rejects.toMatchObject(FINISHED);
				expect(await ids()).toEqual([]);
			});

			it("unbinds a model when the savepoint it was bound to settles", async () => {
				const trx = await begin(c);
				const sp = await trx.transaction();
				const w = new NfWidget();
				w.id = 4;
				w.name = "a";
				w.useTransaction(sp);
				await w.save();
				// Released at the savepoint's own RELEASE, as Lucid does, not when
				// the root settles: the savepoint can no longer run its statements.
				await sp.commit();
				expect(w.$trx).toBeUndefined();
				await trx.commit();
				expect(await ids()).toEqual([4]);
			});
		},
	);
}

suite("sqlite", "sqlite::memory:", "sqlite");
suite("postgres", process.env.ATLAS_TEST_PG_URL ?? "", "postgres");
suite("mysql", process.env.ATLAS_TEST_MYSQL_URL ?? "", "mysql");
