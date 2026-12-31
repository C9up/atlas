import { afterEach, describe, expect, it } from "vitest";
import type { DatabaseConnection } from "../../src/BaseRepository.js";
import {
	BaseEntity,
	BaseRepository,
	BelongsTo,
	CamelCaseNamingStrategy,
	Column,
	column,
	Entity,
	PrimaryKey,
} from "../../src/index.js";
import { clearCastRegistry } from "../../src/query/native.js";
import { repositoryShapeOf } from "../../src/repositoryShape.js";

class Prefixed extends CamelCaseNamingStrategy {
	override columnName(property: string): string {
		return `x_${property}`;
	}
}

/** Answers every read with `rows` and keeps the SQL it was sent. */
function fakeDb(rows: Record<string, unknown>[] = []) {
	const sql: string[] = [];
	const db: DatabaseConnection = {
		dialect: "postgres",
		execute: async (text) => {
			sql.push(text);
			return { rowsAffected: 1 };
		},
		async query<T>(text: string): Promise<T[]> {
			sql.push(text);
			return JSON.parse(JSON.stringify(rows));
		},
	};
	return { db, sql };
}

const UUID = "3f0e8a52-9f57-4f0c-8a39-2a7b8f8b1c11";

afterEach(() => {
	clearCastRegistry();
});

describe("atlas > what the repositories of one class share", () => {
	it("is worked out once per class", () => {
		@Entity("shape_users")
		class User extends BaseEntity {
			@PrimaryKey() declare id: number;
		}
		const first = repositoryShapeOf(User);
		new BaseRepository(User, fakeDb().db);
		expect(repositoryShapeOf(User)).toBe(first);
	});

	it("follows a naming strategy assigned after the first repository", async () => {
		@Entity("shape_docs")
		class Doc extends BaseEntity {
			static namingStrategy: CamelCaseNamingStrategy | undefined;
			@PrimaryKey() declare id: number;
			@Column() declare title: string;
		}
		const before = fakeDb([{ id: 1, title: "a" }]);
		const [plain] = await new BaseRepository(Doc, before.db)
			.query()
			.where("title", "a")
			.exec();
		expect(before.sql[0]).toContain('"title"');
		expect(plain?.title).toBe("a");

		Doc.namingStrategy = new Prefixed();
		const after = fakeDb([{ x_id: 1, x_title: "b" }]);
		const [renamed] = await new BaseRepository(Doc, after.db)
			.query()
			.where("title", "b")
			.exec();
		expect(after.sql[0]).toContain('"x_title"');
		expect(renamed?.title).toBe("b");
	});

	it("follows a strategy assigned on a parent class", () => {
		class Parent extends BaseEntity {
			static namingStrategy: CamelCaseNamingStrategy | undefined;
			@Column() declare title: string;
		}
		@Entity("shape_children")
		class Child extends Parent {
			@PrimaryKey() declare id: number;
		}
		expect(repositoryShapeOf(Child).columnMap.get("title")).toBe("title");
		Parent.namingStrategy = new Prefixed();
		expect(repositoryShapeOf(Child).columnMap.get("title")).toBe("x_title");
	});

	it("follows a column declared after the first repository", () => {
		@Entity("shape_late")
		class Late extends BaseEntity {
			@PrimaryKey() declare id: number;
			declare note: string;
		}
		expect(repositoryShapeOf(Late).validColumns.has("note")).toBe(false);
		Column()(Late.prototype, "note");
		expect(repositoryShapeOf(Late).validColumns.has("note")).toBe(true);
	});

	it("follows a primary key and an alias prefix assigned later", () => {
		class Base extends BaseEntity {
			static columnAliasPrefix: string | undefined = "p";
			static primaryKey: string | undefined;
		}
		@Entity("shape_keys")
		class Keyed extends Base {
			@Column() declare id: number;
			@Column() declare code: string;
		}
		const first = repositoryShapeOf(Keyed);
		expect(first.primaryKey).toBe("id");
		expect([...first.columnByAlias.keys()]).toContain("shape_keys_code");
		Keyed.primaryKey = "code";
		// The parent's value, now the class's own: only the second one counts.
		Object.defineProperty(Keyed, "columnAliasPrefix", { value: "p" });
		const second = repositoryShapeOf(Keyed);
		expect(second.primaryKey).toBe("code");
		expect([...second.columnByAlias.keys()]).toContain("p_code");
	});

	it("publishes the casts again once the registry was cleared", async () => {
		@Entity("shape_owners")
		class Owner extends BaseEntity {
			@PrimaryKey({ generated: "uuid" }) declare id: string;
		}
		@Entity("shape_pets")
		class Pet extends BaseEntity {
			@PrimaryKey() declare id: number;
			@Column() declare ownerId: string;
			@column.dateTime() declare bornAt: unknown;
			@BelongsTo(() => Owner) declare owner: Owner;
		}
		const read = async (): Promise<string | undefined> => {
			const { db, sql } = fakeDb();
			await new BaseRepository(Pet, db).query().where("ownerId", UUID).exec();
			return sql[0];
		};
		const first = await read();
		expect(first).toContain("::uuid");
		clearCastRegistry();
		expect(await read()).toBe(first);
	});

	it("follows a related class whose naming changes", async () => {
		@Entity("shape_teams")
		class Team extends BaseEntity {
			static namingStrategy: CamelCaseNamingStrategy | undefined;
			@PrimaryKey({ generated: "uuid" }) declare id: string;
		}
		@Entity("shape_members")
		class Member extends BaseEntity {
			@PrimaryKey() declare id: number;
			@BelongsTo(() => Team) declare team: Team;
		}
		const first = repositoryShapeOf(Member);
		expect(repositoryShapeOf(Member)).toBe(first);
		Team.namingStrategy = new Prefixed();
		expect(repositoryShapeOf(Member)).not.toBe(first);
	});

	it("does not let two classes on one table keep each other's casts", async () => {
		@Entity("shape_shared")
		class AsUuid extends BaseEntity {
			@PrimaryKey() declare id: number;
			@Column({ type: "uuid" }) declare ref: string;
		}
		@Entity("shape_shared")
		class AsDate extends BaseEntity {
			@PrimaryKey() declare id: number;
			@Column({ type: "date" }) declare ref: string;
		}
		for (let i = 0; i < 2; i++) {
			const a = fakeDb();
			await new BaseRepository(AsUuid, a.db).query().where("ref", UUID).exec();
			expect(a.sql[0]).toContain("::uuid");
			const b = fakeDb();
			await new BaseRepository(AsDate, b.db)
				.query()
				.where("ref", "2026-01-01")
				.exec();
			expect(b.sql[0]).toContain("::date");
		}
	});

	it("keeps an overridden serializer's own object untouched", () => {
		const kept = { from: "override" };
		@Entity("shape_overrides")
		class Doc extends BaseEntity {
			@PrimaryKey() declare id: number;
			protected override serializeAttributes(): Record<string, unknown> {
				return kept;
			}
			protected override serializeComputed(): Record<string, unknown> {
				return { extra: 1 };
			}
		}
		expect(new Doc().toJSON()).toEqual({ from: "override", extra: 1 });
		expect(kept).toEqual({ from: "override" });
	});
});
