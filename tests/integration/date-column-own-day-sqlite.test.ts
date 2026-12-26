/** A date column holds the day of the DateTime's own zone, written or searched. */

import { DateTime } from "@c9up/chronos";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
	BaseModel,
	Column,
	column,
	createNapiConnection,
	HasMany,
	PrimaryKey,
} from "../../src/index.js";
import { setDb } from "../../src/services/db.js";

class Deadline extends BaseModel {
	@PrimaryKey() declare id: number;
	@Column() declare folderId: number;
	@column.date() declare dueOn: DateTime;
}

class Folder extends BaseModel {
	@PrimaryKey() declare id: number;
	@HasMany(() => Deadline) declare deadlines: Deadline[];
}

describe("atlas > integration > @column.date() own day", () => {
	let db: Awaited<ReturnType<typeof createNapiConnection>>;
	const midnightInParis = DateTime.fromISO("2027-03-10T00:00:00", {
		zone: "Europe/Paris",
	});

	beforeAll(async () => {
		db = await createNapiConnection("sqlite::memory:", 1, 1);
		setDb(db);
		await db.execute("CREATE TABLE folders (id INTEGER PRIMARY KEY)");
		await db.execute(
			"CREATE TABLE deadlines (id INTEGER PRIMARY KEY, folder_id INTEGER, due_on DATE)",
		);
		await db.execute("INSERT INTO folders VALUES (1)");
		await Deadline.create({ folderId: 1, dueOn: midnightInParis });
	});
	afterAll(() => db.close());

	it("stores it and reads the same day back", async () => {
		expect(await db.query("SELECT due_on FROM deadlines")).toEqual([
			{ due_on: "2027-03-10" },
		]);
		const found = await Deadline.findOrFail(1);
		expect(found.dueOn.toISODate()).toBe("2027-03-10");
	});

	it("finds it, directly and through a relation", async () => {
		const direct = await Deadline.query()
			.where("dueOn", midnightInParis)
			.exec();
		expect(direct).toHaveLength(1);
		const through = await Folder.query()
			.whereHas("deadlines", (q) => q.where("dueOn", midnightInParis))
			.exec();
		expect(through).toHaveLength(1);
	});
});
