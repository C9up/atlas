import { afterEach, describe, expect, it, vi } from "vitest";
import {
	BaseEntity,
	BelongsTo,
	CamelCaseNamingStrategy,
	Column,
	column,
	computed,
	Entity,
	getDateColumnConfig,
	PrimaryKey,
} from "../../src/index.js";

class UpperNaming extends CamelCaseNamingStrategy {
	override serializedName(property: string): string {
		return property.toUpperCase();
	}
}

/** A date value as a hydrated column holds one. */
const instant = { toISO: () => "2026-01-02T03:04:05.000Z" };

afterEach(() => {
	vi.restoreAllMocks();
});

describe("atlas > what toJSON reads per class", () => {
	it("reads the decorators' metadata once, not for every entity", () => {
		@Entity("authors")
		class Author extends BaseEntity {
			@PrimaryKey() declare id: number;
		}
		@Entity("posts")
		class Post extends BaseEntity {
			@PrimaryKey() declare id: number;
			@Column({ serializeAs: "headline" }) declare title: string;
			@column.dateTime() declare createdAt: unknown;
			@BelongsTo(() => Author) declare author: Author;
			@computed()
			get shout(): string {
				return `${this.title}!`;
			}
		}
		const make = (id: number): Post => {
			const author = Object.assign(new Author(), { id: 7 });
			return Object.assign(new Post(), {
				id,
				title: "Hi",
				createdAt: instant,
				author,
			});
		};
		const expected = {
			headline: "Hi",
			createdAt: "2026-01-02T03:04:05.000Z",
			author: { id: 7 },
			shout: "Hi!",
		};
		expect(make(1).toJSON()).toEqual({ id: 1, ...expected });

		const second = make(2);
		const reads = vi.spyOn(Reflect, "getOwnMetadata");
		expect(second.toJSON()).toEqual({ id: 2, ...expected });
		expect(reads).not.toHaveBeenCalled();
	});

	it("follows a decorator applied after the class was first serialized", () => {
		@Entity("users")
		class User extends BaseEntity {
			@PrimaryKey() declare id: number;
			@Column() declare password: string;
			@Column() declare seenAt: unknown;
			get initials(): string {
				return "AL";
			}
		}
		const user = Object.assign(new User(), {
			id: 1,
			password: "secret",
			seenAt: instant,
		});
		expect(user.toJSON()).toEqual({
			id: 1,
			password: "secret",
			seenAt: instant,
		});

		Column({ serializeAs: null })(User.prototype, "password");
		column.dateTime()(User.prototype, "seenAt");
		const getter = Object.getOwnPropertyDescriptor(User.prototype, "initials");
		computed()(User.prototype, "initials", getter ?? {});
		expect(user.toJSON()).toEqual({
			id: 1,
			seenAt: "2026-01-02T03:04:05.000Z",
			initials: "AL",
		});
	});

	it("follows a naming strategy assigned after the class was first serialized", () => {
		@Entity("tags")
		class Tag extends BaseEntity {
			static namingStrategy = new CamelCaseNamingStrategy();
			@PrimaryKey() declare id: number;
		}
		const tag = Object.assign(new Tag(), { id: 1 });
		expect(tag.toJSON()).toEqual({ id: 1 });
		Tag.namingStrategy = new UpperNaming();
		expect(tag.toJSON()).toEqual({ ID: 1 });
	});

	it("keeps a parent and its subclass apart", () => {
		@Entity("people")
		class Person extends BaseEntity {
			@PrimaryKey() declare id: number;
			@Column() declare email: string;
		}
		@Entity("staff")
		class Staff extends Person {
			@Column({ serializeAs: null }) declare email: string;
		}
		const fields = { id: 1, email: "a@b.c" };
		for (let pass = 0; pass < 2; pass++) {
			expect(Object.assign(new Person(), fields).toJSON()).toEqual(fields);
			expect(Object.assign(new Staff(), fields).toJSON()).toEqual({ id: 1 });
		}
	});

	it("hands out a date config the caller may edit", () => {
		@Entity("events")
		class Event extends BaseEntity {
			@PrimaryKey() declare id: number;
			@column.dateTime() declare at: unknown;
		}
		const event = Object.assign(new Event(), { id: 1, at: instant });
		event.toJSON();
		const config = getDateColumnConfig(Event);
		delete config.at;
		expect(event.toJSON().at).toBe("2026-01-02T03:04:05.000Z");
	});
});
