/**
 * A preloaded related row is mapped like the same row loaded directly: a
 * column the related model does not declare lands in `$extras` (Lucid
 * `$consumeAdapterResult`, used for related rows too).
 *
 * The preload loader had its own copy of the row mapping and dropped every
 * undeclared key, so a column of the related table, or a `withCount()` asked
 * for in the preload callback, never reached the preloaded instances.
 */
import "reflect-metadata";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
	type AsyncDatabaseConnection,
	createNapiConnection,
} from "../../src/adapters/NapiDbAdapter.js";
import {
	BaseEntity,
	BaseRepository,
	Column,
	Entity,
	HasMany,
	PrimaryKey,
} from "../../src/index.js";
import type { ModelQuery } from "../../src/ModelQuery.js";

@Entity("pu_reviews")
class PuReview extends BaseEntity {
	@PrimaryKey() declare id: number;
	@Column() declare bookId: number;
}

@Entity("pu_books")
class PuBook extends BaseEntity {
	@PrimaryKey() declare id: number;
	@Column() declare authorId: number;
	@Column() declare title: string;
	@HasMany(() => PuReview, { foreignKey: "bookId" })
	declare reviews: PuReview[];
}

@Entity("pu_authors")
class PuAuthor extends BaseEntity {
	@PrimaryKey() declare id: number;
	@HasMany(() => PuBook, { foreignKey: "authorId" })
	declare books: PuBook[];
}

let conn: AsyncDatabaseConnection;

beforeAll(async () => {
	conn = await createNapiConnection("sqlite::memory:", 1, 1);
	await conn.execute("CREATE TABLE pu_authors (id INTEGER PRIMARY KEY)");
	// `isbn` is a column of the table the model does not declare.
	await conn.execute(
		"CREATE TABLE pu_books (id INTEGER PRIMARY KEY, author_id INTEGER, title TEXT, isbn TEXT)",
	);
	await conn.execute(
		"CREATE TABLE pu_reviews (id INTEGER PRIMARY KEY, book_id INTEGER)",
	);
	await conn.execute("INSERT INTO pu_authors (id) VALUES (1)");
	await conn.execute(
		"INSERT INTO pu_books (id, author_id, title, isbn) VALUES (10, 1, 'dune', 'X-1')",
	);
	await conn.execute(
		"INSERT INTO pu_reviews (id, book_id) VALUES (100, 10), (101, 10)",
	);
});

afterAll(async () => {
	await conn.close();
});

async function preloadedBook(
	callback?: (query: ModelQuery<BaseEntity>) => void,
): Promise<PuBook | undefined> {
	const authors = await new BaseRepository(PuAuthor, conn)
		.query()
		.preload("books", callback)
		.exec();
	return authors[0]?.books[0];
}

describe("atlas > preloaded rows map like directly loaded rows", () => {
	it("keeps an undeclared column of the related table in $extras", async () => {
		const direct = await new BaseRepository(PuBook, conn).find(10);
		const preloaded = await preloadedBook();

		expect(direct?.$extras).toEqual({ isbn: "X-1" });
		expect(preloaded?.$extras).toEqual({ isbn: "X-1" });
		expect(preloaded?.title).toBe("dune");
	});

	it("keeps a withCount() asked for in the preload callback", async () => {
		const preloaded = await preloadedBook((q) => q.withCount("reviews"));

		expect(preloaded?.$extras.reviews_count).toBe(2);
	});
});
