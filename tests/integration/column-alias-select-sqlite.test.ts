/**
 * `BaseModel.columnsForSelect()` / `$getColumnAlias()` / `static
 * columnAliasPrefix` (Lucid 22.5): select every column of a model,
 * table-qualified and aliased, so a join cannot clash on a shared name.
 */
import "reflect-metadata";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
	type AsyncDatabaseConnection,
	createNapiConnection,
} from "../../src/adapters/NapiDbAdapter.js";
import { BaseModel, Column, HasMany, PrimaryKey } from "../../src/index.js";
import { clearDb, setDb } from "../../src/services/db.js";

class Author extends BaseModel {
	static override table = "authors";
	@PrimaryKey() declare id: number;
	@Column() declare fullName: string;
	@Column({ columnName: "mail_addr" }) declare email: string;
	@HasMany(() => Book) declare books: Book[];
}

class Book extends BaseModel {
	static override table = "books";
	static override columnAliasPrefix = "b";
	@PrimaryKey() declare id: number;
	@Column() declare authorId: number;
	@Column() declare fullName: string;
}

// Maps its own table and inherits Book's columns, but not Book's prefix.
class Ebook extends Book {
	static override table = "ebooks";
	@Column() declare fileSize: number;
}

let conn: AsyncDatabaseConnection;

beforeAll(async () => {
	conn = await createNapiConnection("sqlite::memory:", 1, 1);
	await conn.execute(
		"CREATE TABLE authors (id INTEGER PRIMARY KEY, full_name TEXT, mail_addr TEXT)",
	);
	await conn.execute(
		"CREATE TABLE books (id INTEGER PRIMARY KEY, author_id INTEGER, full_name TEXT)",
	);
	await conn.execute(
		"INSERT INTO authors (id, full_name, mail_addr) VALUES (1, 'Ann', 'ann@x.test')",
	);
	await conn.execute(
		"INSERT INTO books (id, author_id, full_name) VALUES (7, 1, 'Dune')",
	);
	setDb(conn);
});

afterAll(async () => {
	clearDb(conn);
	await conn?.close();
});

describe("atlas > BaseModel column alias selection", () => {
	it("aliases each column with the table by default, honouring columnName", () => {
		expect(Author.$getColumnAlias("full_name")).toBe("authors_full_name");
		expect(Author.columnsForSelect()).toEqual({
			authors_id: "authors.id",
			authors_full_name: "authors.full_name",
			authors_mail_addr: "authors.mail_addr",
		});
	});

	it("uses columnAliasPrefix in place of the table in the alias only", () => {
		expect(Book.$getColumnAlias("id")).toBe("b_id");
		expect(Book.columnsForSelect()).toEqual({
			b_id: "books.id",
			b_author_id: "books.author_id",
			b_full_name: "books.full_name",
		});
	});

	it("a subclass keeps the inherited columns but not the parent's prefix", () => {
		expect(Ebook.$getColumnAlias("id")).toBe("ebooks_id");
		expect(Ebook.columnsForSelect()).toEqual({
			ebooks_id: "ebooks.id",
			ebooks_author_id: "ebooks.author_id",
			ebooks_full_name: "ebooks.full_name",
			ebooks_file_size: "ebooks.file_size",
		});
	});

	it("selects both sides of a join without a column clash", async () => {
		const rows = await Author.query()
			.select(Author.columnsForSelect(), Book.columnsForSelect())
			.join("books", "authors.id", "books.author_id")
			.pojo();
		expect(rows).toEqual([
			{
				authors_id: 1,
				authors_full_name: "Ann",
				authors_mail_addr: "ann@x.test",
				b_id: 7,
				b_author_id: 1,
				b_full_name: "Dune",
			},
		]);
	});

	it("hydrates a model from its aliased columns", async () => {
		const author = await Author.query()
			.select(Author.columnsForSelect())
			.firstOrFail();
		expect(author.id).toBe(1);
		expect(author.fullName).toBe("Ann");
		expect(author.email).toBe("ann@x.test");
		expect(author.$extras).toEqual({});
		expect(author.$isPersisted).toBe(true);
	});

	it("hydrates from aliases built on a custom columnAliasPrefix", async () => {
		const book = await Book.query()
			.select(Book.columnsForSelect())
			.firstOrFail();
		expect(book.id).toBe(7);
		expect(book.authorId).toBe(1);
		expect(book.fullName).toBe("Dune");
		expect(book.$extras).toEqual({});
	});

	it("hydrates the model side of a join, the joined side going to $extras", async () => {
		const author = await Author.query()
			.select(Author.columnsForSelect(), Book.columnsForSelect())
			.join("books", "authors.id", "books.author_id")
			.firstOrFail();
		expect(author.id).toBe(1);
		expect(author.fullName).toBe("Ann");
		expect(author.email).toBe("ann@x.test");
		expect(author.$extras).toEqual({
			b_id: 7,
			b_author_id: 1,
			b_full_name: "Dune",
		});
	});

	it("hydrates aliased rows on both sides of a preload", async () => {
		const author = await Author.query()
			.select(Author.columnsForSelect())
			.preload("books", (q) => q.select(Book.columnsForSelect()))
			.firstOrFail();
		expect(author.fullName).toBe("Ann");
		expect(author.books.map((b) => [b.id, b.authorId, b.fullName])).toEqual([
			[7, 1, "Dune"],
		]);
	});
});
