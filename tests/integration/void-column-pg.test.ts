/**
 * A Postgres result column of type `void`, against a REAL PostgreSQL, gated
 * on ATLAS_TEST_PG_URL.
 *
 * A function returning `void` (`pg_sleep`, `pg_notify`, an application
 * function declared `RETURNS void`) yields a `void` column. The driver had no
 * decoder for it and failed the whole query. node-postgres reads the empty
 * text output as `''`, a NULL as `null`.
 */
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
	type AsyncDatabaseConnection,
	createNapiConnection,
} from "../../src/adapters/NapiDbAdapter.js";
import { setAtlasDialect } from "../../src/query/native.js";
import { createDbService } from "../../src/services/db.js";

const PG_URL = process.env.ATLAS_TEST_PG_URL ?? "";
const describePg = PG_URL ? describe : describe.skip;

describePg("atlas > Postgres void columns", () => {
	let conn: AsyncDatabaseConnection;

	beforeAll(async () => {
		setAtlasDialect("postgres");
		conn = await createNapiConnection(PG_URL, 1, 2);
		await conn.execute(
			"CREATE OR REPLACE FUNCTION atlas_void_touch(n int) RETURNS void LANGUAGE plpgsql AS 'BEGIN END'",
		);
		// A `LANGUAGE sql` function returning void yields NULL, in psql too.
		await conn.execute(
			"CREATE OR REPLACE FUNCTION atlas_void_sql(n int) RETURNS void LANGUAGE sql AS 'SELECT 1'",
		);
	});

	afterAll(async () => {
		await conn.execute("DROP FUNCTION IF EXISTS atlas_void_touch(int)");
		await conn.execute("DROP FUNCTION IF EXISTS atlas_void_sql(int)");
		await conn.close();
	});

	it("reads a void cell as an empty string, beside the other columns", async () => {
		const rows = await conn.query("SELECT pg_sleep(0) AS slept, 7 AS n", []);
		expect(rows).toEqual([{ slept: "", n: 7 }]);
	});

	it("reads an application function returning void, with a bound parameter", async () => {
		const rows = await conn.query("SELECT atlas_void_touch($1) AS done", [3]);
		expect(rows).toEqual([{ done: "" }]);
	});

	it("reads a NULL void as null", async () => {
		const rows = await conn.query(
			"SELECT NULL::void AS nothing, atlas_void_sql($1) AS from_sql",
			[1],
		);
		expect(rows).toEqual([{ nothing: null, from_sql: null }]);
	});

	it("goes through db.rawQuery() as well", async () => {
		const db = createDbService(() => conn);
		const rows = await db.rawQuery(
			"SELECT pg_notify('atlas_void', 'x') AS sent",
		);
		expect(rows).toEqual([{ sent: "" }]);
	});
});
