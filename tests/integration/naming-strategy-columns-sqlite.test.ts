/**
 * A model naming strategy's `columnName()` decides the database column of
 * every declared property that has no explicit `@Column({ columnName })`, on
 * every path: insert, find, where/orderBy, update, hydration, serialization,
 * relation keys and `columnsForSelect()`. The strategy here is NOT snake_case
 * (`fullName` -> `FullName`), so a path that still snake-cases targets a column
 * that does not exist.
 */
import "reflect-metadata";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
	type AsyncDatabaseConnection,
	createNapiConnection,
} from "../../src/adapters/NapiDbAdapter.js";
import {
	BaseModel,
	CamelCaseNamingStrategy,
	Column,
	defaultNamingStrategy,
	HasMany,
	type NamingStrategy,
	PrimaryKey,
} from "../../src/index.js";
import { clearDb, setDb } from "../../src/services/db.js";

/** Legacy schema: PascalCase columns (`fullName` -> `FullName`). */
class PascalColumns extends CamelCaseNamingStrategy {
	override columnName(propertyName: string): string {
		return propertyName.charAt(0).toUpperCase() + propertyName.slice(1);
	}
}

class Pet extends BaseModel {
	static override table = "pets";
	static override namingStrategy = new PascalColumns();
	@PrimaryKey() declare id: number;
	@Column() declare personId: number;
	@Column() declare petName: string;
}

class Person extends BaseModel {
	static override table = "people";
	static override namingStrategy = new PascalColumns();
	@PrimaryKey() declare id: number;
	@Column() declare fullName: string;
	@Column({ columnName: "mail" }) declare emailAddress: string;
	@HasMany(() => Pet) declare pets: Pet[];
}

// The strategy is assigned after the class body, once the decorators have run.
class LateBadge extends BaseModel {
	static override table = "late_badges";
	static override namingStrategy: NamingStrategy = defaultNamingStrategy;
	@PrimaryKey() declare id: number;
	@Column() declare badgeLabel: string;
}
LateBadge.namingStrategy = new PascalColumns();

// A column keeps the strategy of the class that declared it, as upstream
// resolves it on the declaring model: `createdOn` is declared on a model with
// the default strategy, `badgeCode` on the subclass with the PascalCase one.
class Stamp extends BaseModel {
	static override table = "stamps";
	@PrimaryKey() declare id: number;
	@Column() declare createdOn: string;
}
class LegacyStamp extends Stamp {
	static override table = "legacy_stamps";
	static override namingStrategy = new PascalColumns();
	@Column() declare badgeCode: string;
}

let conn: AsyncDatabaseConnection;

async function rawRows(sql: string): Promise<Record<string, unknown>[]> {
	return conn.query<Record<string, unknown>>(sql);
}

beforeAll(async () => {
	conn = await createNapiConnection("sqlite::memory:", 1, 1);
	await conn.execute(
		'CREATE TABLE people ("Id" INTEGER PRIMARY KEY, "FullName" TEXT, mail TEXT)',
	);
	await conn.execute(
		'CREATE TABLE pets ("Id" INTEGER PRIMARY KEY, "PersonId" INTEGER, "PetName" TEXT)',
	);
	await conn.execute(
		'CREATE TABLE late_badges ("Id" INTEGER PRIMARY KEY, "BadgeLabel" TEXT)',
	);
	setDb(conn);
});

afterAll(async () => {
	clearDb(conn);
	await conn?.close();
});

describe("atlas > naming strategy columnName (sqlite, e2e)", () => {
	it("create() writes the strategy's columns", async () => {
		await Person.create({ id: 1, fullName: "Ann Lee", emailAddress: "a@x" });
		expect(
			await rawRows('SELECT "Id", "FullName", mail FROM people WHERE "Id" = 1'),
		).toEqual([{ Id: 1, FullName: "Ann Lee", mail: "a@x" }]);
	});

	it("find() hydrates the strategy's columns back onto the properties", async () => {
		const found = await Person.find(1);
		expect(found?.id).toBe(1);
		expect(found?.fullName).toBe("Ann Lee");
		expect(found?.emailAddress).toBe("a@x");
		expect(found?.$extras).toEqual({});
	});

	it("where()/orderBy() on a property use the strategy's column", async () => {
		await Person.create({ id: 2, fullName: "Bob Ray", emailAddress: "b@x" });
		const query = Person.query()
			.where("fullName", "Bob Ray")
			.orderBy("fullName", "desc");
		expect(query.toSQL().sql).toContain('"FullName"');
		expect(query.toSQL().sql).not.toContain("full_name");
		const rows = await query;
		expect(rows.map((p) => p.id)).toEqual([2]);
	});

	it("save() and a bulk update() write the strategy's column", async () => {
		const person = await Person.findOrFail(1);
		person.fullName = "Ann Moss";
		await person.save();
		expect(
			await rawRows('SELECT "FullName" FROM people WHERE "Id" = 1'),
		).toEqual([{ FullName: "Ann Moss" }]);

		await Person.query().where("id", 2).update({ fullName: "Bob Kay" });
		expect(
			await rawRows('SELECT "FullName" FROM people WHERE "Id" = 2'),
		).toEqual([{ FullName: "Bob Kay" }]);
	});

	it("serializes a fetched row under its properties and merges a column-keyed payload", async () => {
		const person = await Person.findOrFail(1);
		expect(person.toJSON()).toEqual({
			id: 1,
			fullName: "Ann Moss",
			emailAddress: "a@x",
		});
		person.merge({ FullName: "Ann Cole" });
		expect(person.fullName).toBe("Ann Cole");
	});

	it("preloads a hasMany through the strategy's default foreign key column", async () => {
		await Pet.create({ id: 10, personId: 1, petName: "Rex" });
		const [ann] = await Person.query().where("id", 1).preload("pets");
		expect(ann?.pets.map((p) => p.petName)).toEqual(["Rex"]);
	});

	it("columnsForSelect() names the strategy's columns", () => {
		expect(Person.columnsForSelect()).toEqual({
			people_Id: "people.Id",
			people_FullName: "people.FullName",
			people_mail: "people.mail",
		});
	});

	it("applies a strategy assigned after the decorators ran", async () => {
		await LateBadge.create({ id: 1, badgeLabel: "gold" });
		expect(await rawRows('SELECT "BadgeLabel" FROM late_badges')).toEqual([
			{ BadgeLabel: "gold" },
		]);
		expect((await LateBadge.findOrFail(1)).badgeLabel).toBe("gold");
	});

	it("an inherited column keeps the strategy of the class that declared it", () => {
		expect(LegacyStamp.columnsForSelect()).toEqual({
			legacy_stamps_id: "legacy_stamps.id",
			legacy_stamps_created_on: "legacy_stamps.created_on",
			legacy_stamps_BadgeCode: "legacy_stamps.BadgeCode",
		});
	});
});
