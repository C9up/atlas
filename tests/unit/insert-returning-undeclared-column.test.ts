/**
 * A column the model does not declare, returned by an INSERT, lands where the
 * same column lands when a SELECT returns it: in `$extras` (Lucid
 * `$consumeAdapterResult`).
 *
 * `create()` and `createMany()` mapped each RETURNING column through
 * `snakeToCamel`, so an undeclared `ticket_no` became a `ticketNo` property on
 * the entity while `find()` put it in `$extras.ticket_no`. Atlas's own
 * RETURNING names only declared columns; the connection below answers every
 * INSERT with `RETURNING *`, as a connection may return more than was asked.
 */
import "reflect-metadata";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
	type AsyncDatabaseConnection,
	createNapiConnection,
} from "../../src/adapters/NapiDbAdapter.js";
import type { DatabaseConnection } from "../../src/BaseRepository.js";
import {
	BaseEntity,
	BaseRepository,
	Column,
	Entity,
	PrimaryKey,
} from "../../src/index.js";

@Entity("ru_tickets")
class RuTicket extends BaseEntity {
	@PrimaryKey() declare id: number;
	@Column() declare title: string;
}

let native: AsyncDatabaseConnection;
let conn: DatabaseConnection;

beforeAll(async () => {
	native = await createNapiConnection("sqlite::memory:", 1, 1);
	await native.execute(
		"CREATE TABLE ru_tickets (id INTEGER PRIMARY KEY, title TEXT, ticket_no INTEGER NOT NULL DEFAULT 42)",
	);
	conn = {
		dialect: "sqlite",
		execute: (sql, params) => native.execute(sql, params),
		query: (sql, params) =>
			native.query(sql.replace(/ RETURNING .*$/i, " RETURNING *"), params),
	};
});

afterAll(async () => {
	await native.close();
});

describe("atlas > INSERT RETURNING maps rows like hydration", () => {
	it("puts an undeclared column returned by create() in $extras, as find() does", async () => {
		const repo = new BaseRepository(RuTicket, conn);
		const created = await repo.create({ title: "one" });
		const found = await repo.find(created.id);

		expect(found?.$extras).toEqual({ ticket_no: 42 });
		expect(created.$extras).toEqual({ ticket_no: 42 });
		expect(Object.hasOwn(created, "ticketNo")).toBe(false);
	});

	it("puts an undeclared column returned by createMany() in $extras", async () => {
		const repo = new BaseRepository(RuTicket, conn);
		const created = await repo.createMany([{ title: "a" }, { title: "b" }]);

		expect(created.map((t) => t.$extras)).toEqual([
			{ ticket_no: 42 },
			{ ticket_no: 42 },
		]);
		expect(created.some((t) => Object.hasOwn(t, "ticketNo"))).toBe(false);
	});
});
