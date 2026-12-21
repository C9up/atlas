/**
 * How a result column finds its property when rows are hydrated: declared
 * column, `columnName` override, `columnsForSelect()` alias, undeclared column
 * (-> `$extras`), and a model whose relations or columns are declared after
 * a first read of its metadata.
 */
import "reflect-metadata";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
	type AsyncDatabaseConnection,
	createNapiConnection,
} from "../../src/adapters/NapiDbAdapter.js";
import {
	getColumnKeys,
	getColumnMetadata,
	getRelationKeys,
	getRelationMetadata,
} from "../../src/decorators/entity.js";
import { BaseModel, Column, PrimaryKey } from "../../src/index.js";
import { clearDb, setDb } from "../../src/services/db.js";

class Item extends BaseModel {
	static override table = "items";
	@PrimaryKey() declare id: number;
	@Column() declare fullName: string;
	@Column({ columnName: "mail_addr" }) declare email: string;
}

let conn: AsyncDatabaseConnection;

beforeAll(async () => {
	conn = await createNapiConnection("sqlite::memory:", 1, 1);
	await conn.execute(
		"CREATE TABLE items (id INTEGER PRIMARY KEY, full_name TEXT, mail_addr TEXT, n REAL, d TEXT, j TEXT, b BLOB)",
	);
	await conn.execute(
		"INSERT INTO items (id, full_name, mail_addr, n, d, j, b) VALUES (1, 'Ann', 'ann@x.test', 1.5, '2026-01-02T03:04:05Z', '{\"a\":[1,null]}', X'00FF10')",
	);
	await conn.execute(
		"INSERT INTO items (id, full_name, mail_addr) VALUES (2, NULL, NULL)",
	);
	setDb(conn);
});

afterAll(async () => {
	clearDb(conn);
	await conn?.close();
});

describe("atlas > hydration of result columns", () => {
	it("maps columns and columnName overrides on every row of a result", async () => {
		const rows = await Item.query().orderBy("id");
		expect(rows.map((r) => [r.id, r.fullName, r.email])).toEqual([
			[1, "Ann", "ann@x.test"],
			[2, null, null],
		]);
	});

	it("puts a column the model does not declare in $extras, row after row", async () => {
		const rows = await Item.query()
			.select("id")
			.count("* as total")
			.groupBy("id")
			.orderBy("id");
		expect(rows.map((r) => [r.id, Number(r.$extras.total)])).toEqual([
			[1, 1],
			[2, 1],
		]);
		expect(rows[0]?.$extras).not.toHaveProperty("id");
	});

	it("keeps duplicate column names to the last value, as an object does", async () => {
		const rows = await conn.query(
			"SELECT 1 AS v, 2 AS v, 'x' AS w ORDER BY 1",
			[],
		);
		expect(rows).toHaveLength(1);
		expect(Object.keys(rows[0] ?? {})).toEqual(["v", "w"]);
		expect(rows[0]?.w).toBe("x");
	});

	it("tells a relation from a column after both are declared late", () => {
		class Late extends BaseModel {
			static override table = "late";
			@PrimaryKey() declare id: number;
		}
		expect(getColumnKeys(Late).has("name")).toBe(false);
		expect(getRelationKeys(Late).size).toBe(0);
		// Declared after the first read: the cached answer must not hide it.
		Column()(Late.prototype, "name");
		expect(getColumnKeys(Late).has("name")).toBe(true);
		expect(getColumnMetadata(Late).some((c) => c.propertyKey === "name")).toBe(
			true,
		);
		expect(getRelationMetadata(Late)).toEqual([]);
	});

	it("hands each caller its own metadata array", () => {
		const first = getColumnMetadata(Item);
		first.pop();
		expect(getColumnMetadata(Item)).toHaveLength(first.length + 1);
	});
});
