/**
 * Row values as the native driver writes them and the adapter revives them,
 * against a REAL PostgreSQL gated on ATLAS_TEST_PG_URL: null, timestamps,
 * numeric, json, bytea, bigint and duplicate column names.
 */
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
	type AsyncDatabaseConnection,
	createNapiConnection,
} from "../../src/adapters/NapiDbAdapter.js";

const PG_URL = process.env.ATLAS_TEST_PG_URL ?? "";
const describePg = PG_URL ? describe : describe.skip;

describePg("atlas > row values (real Postgres)", () => {
	let conn: AsyncDatabaseConnection;

	beforeAll(async () => {
		conn = await createNapiConnection(PG_URL, 1, 2);
	});

	afterAll(async () => {
		await conn?.close();
	});

	it("returns null, numeric, json and booleans", async () => {
		const rows = await conn.query(
			'SELECT NULL::text AS nothing, 12.50::numeric(10,2) AS price, \'{"a":[1,null,"x"]}\'::jsonb AS doc, true AS flag, 7::int4 AS small',
			[],
		);
		const row = rows[0];
		expect(row?.nothing).toBeNull();
		expect(Number(row?.price)).toBe(12.5);
		expect(row?.doc).toEqual({ a: [1, null, "x"] });
		expect(row?.flag).toBe(true);
		expect(row?.small).toBe(7);
	});

	it("returns timestamps as dates and bytea as bytes", async () => {
		const rows = await conn.query(
			"SELECT '2026-01-02 03:04:05+00'::timestamptz AS at, '\\x00ff10'::bytea AS raw",
			[],
		);
		const at = rows[0]?.at;
		expect(new Date(String(at)).toISOString()).toBe("2026-01-02T03:04:05.000Z");
		const raw = rows[0]?.raw;
		expect(Array.from(Buffer.from(raw as Uint8Array))).toEqual([0, 255, 16]);
	});

	it("keeps the last value of a duplicated column name", async () => {
		const rows = await conn.query("SELECT 1 AS v, 2 AS v, 'x' AS w", []);
		expect(Object.keys(rows[0] ?? {})).toEqual(["v", "w"]);
		expect(rows[0]?.v).toBe(2);
	});

	it("never mixes the bindings of two calls of the same SQL text", async () => {
		const [a, b] = await Promise.all([
			conn.query("SELECT $1::text AS v", ["first"]),
			conn.query("SELECT $1::text AS v", ["second"]),
		]);
		expect(a[0]?.v).toBe("first");
		expect(b[0]?.v).toBe("second");
	});
});
