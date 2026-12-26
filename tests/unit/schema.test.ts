import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { Migration, RawSql, Schema, TableBuilder } from "../../src/index.js";
import type { DatabaseAdapter } from "../../src/schema/MigrationRunner.js";

const pg = "postgres" as const;
const sqlite = "sqlite" as const;

import { Database } from "../../src/testing/TestDatabase.js";

/** The row at `index`, which the test expects the result to contain. */
function at<T>(rows: readonly T[], index: number): T {
	const row = rows[index];
	if (row === undefined) throw new Error(`expected a row at index ${index}`);
	return row;
}

/** The first row of a result the query is expected to return at least one of. */
function first<T>(rows: readonly T[]): T {
	const [row] = rows;
	if (row === undefined) throw new Error("expected at least one row");
	return row;
}

let db: Database;
let adapter: DatabaseAdapter;

beforeEach(async () => {
	db = await Database.memory();
	adapter = db.asAdapter();
});

afterEach(async () => {
	await db.close();
});

describe("atlas > SchemaBuilder > SQL generation", () => {
	it("quotes literal defaults and emits raw() verbatim (Lucid/Knex semantics)", () => {
		const b = new TableBuilder("t");
		b.text("status").notNullable().defaultTo("new");
		b.integer("count").notNullable().defaultTo(0);
		b.boolean("active").notNullable().defaultTo(false);
		b.text("note").notNullable().defaultTo("it's ok");
		b.timestamp("created_at").notNullable().defaultTo(new RawSql("NOW()"));

		const sql = b.toStatements(pg).join("\n");
		expect(sql).toContain("DEFAULT 'new'"); // string → quoted literal
		expect(sql).toContain("DEFAULT 0"); // number → literal
		expect(sql).toContain("DEFAULT false"); // boolean → literal
		expect(sql).toContain("DEFAULT 'it''s ok'"); // embedded quote escaped
		expect(sql).toContain("DEFAULT NOW()"); // raw() → verbatim, unquoted
	});

	it("generates valid Postgres CREATE TABLE", () => {
		const builder = new TableBuilder("orders");
		builder.uuid("id").primary().defaultTo(new RawSql("gen_random_uuid()"));
		builder.string("status", 50).notNullable().defaultTo("pending");
		builder.decimal("total", 10, 2).notNullable();
		builder
			.timestamp("created_at")
			.notNullable()
			.defaultTo(new RawSql("NOW()"));

		const sql = builder.toStatements(pg).join("\n");
		expect(sql).toContain('CREATE TABLE "orders"');
		expect(sql).toContain('"id" UUID PRIMARY KEY DEFAULT gen_random_uuid()');
		expect(sql).toContain('"status" VARCHAR(50) NOT NULL');
		expect(sql).toContain('"total" DECIMAL(10, 2) NOT NULL');
	});

	it("generates valid SQLite CREATE TABLE", () => {
		const builder = new TableBuilder("users");
		builder.uuid("id").primary();
		builder.string("name").notNullable();
		builder.boolean("active");

		const sql = builder.toStatements(sqlite).join("\n");
		expect(sql).toContain('"id" TEXT PRIMARY KEY');
		expect(sql).toContain('"name" TEXT NOT NULL');
		expect(sql).toContain('"active" INTEGER');
	});

	it("refuses a SQLite decimal wider than a double represents exactly", () => {
		// SQLite has no decimal type: the mapping is REAL, an IEEE-754 double
		// exact to 15 significant digits, so a DECIMAL(28, 10) was truncated on
		// every write with nothing said. Declaring the column DECIMAL(p, s)
		// instead does not help — NUMERIC affinity converts the text to REAL —
		// and TEXT affinity would break every numeric comparison. So it fails
		// here, while it is still a schema.
		const wide = new TableBuilder("dividends");
		wide.decimal("amount", 28, 10).notNullable();
		expect(() => wide.toStatements(sqlite)).toThrow(
			expect.objectContaining({ code: "E_SQLITE_DECIMAL_PRECISION" }),
		);

		// Postgres and the widths an app actually declares are untouched.
		expect(wide.toStatements(pg).join("\n")).toContain(
			'"amount" DECIMAL(28, 10) NOT NULL',
		);
		const narrow = new TableBuilder("orders");
		narrow.decimal("total", 10, 2).notNullable();
		expect(narrow.toStatements(sqlite).join("\n")).toContain(
			'"total" REAL NOT NULL',
		);
	});

	it("supports id() and timestamps() shortcuts", () => {
		const builder = new TableBuilder("products");
		builder.id();
		builder.timestamps();
		const sql = builder.toStatements(pg).join("\n");
		expect(sql).toContain('"id" UUID PRIMARY KEY DEFAULT gen_random_uuid()');
		expect(sql).toMatch(
			/"created_at" TIMESTAMP NOT NULL DEFAULT \(?CURRENT_TIMESTAMP\)?/,
		);
		expect(sql).toMatch(
			/"updated_at" TIMESTAMP NOT NULL DEFAULT \(?CURRENT_TIMESTAMP\)?/,
		);
	});

	it("timestamps(true, false) leaves the columns nullable with no default (Lucid)", () => {
		const builder = new TableBuilder("products");
		builder.timestamps(true, false);
		const sql = builder.toStatements(pg).join("\n");
		expect(sql).toContain('"created_at" TIMESTAMP');
		expect(sql).not.toContain('created_at" TIMESTAMP NOT NULL');
		expect(sql).not.toContain("DEFAULT CURRENT_TIMESTAMP");
	});

	it("timestamps(false, false) gives the upstream bare form: nullable dateTime, no default", () => {
		// The named deviation: a bare timestamps() here is NOT NULL DEFAULT
		// CURRENT_TIMESTAMP; a ported migration spells the upstream default.
		const ported = new TableBuilder("products");
		ported.timestamps(false, false);
		const bare = new TableBuilder("products");
		bare.dateTime("created_at");
		bare.dateTime("updated_at");
		expect(ported.toStatements(pg)).toEqual(bare.toStatements(pg));
		expect(ported.toStatements(pg).join("\n")).not.toContain("NOT NULL");
	});

	it("timestamptz() emits TIMESTAMPTZ on Postgres, degrades elsewhere", () => {
		const mysql = "mysql" as const;
		const make = () => {
			const b = new TableBuilder("events");
			b.timestamptz("occurred_at").notNullable();
			return b;
		};
		expect(make().toStatements(pg).join("\n")).toContain(
			'"occurred_at" TIMESTAMPTZ NOT NULL',
		);
		expect(make().toStatements(mysql).join("\n")).toContain(
			"`occurred_at` TIMESTAMP NOT NULL",
		);
		expect(make().toStatements(sqlite).join("\n")).toContain(
			'"occurred_at" TEXT NOT NULL',
		);
	});

	// ─── Portability tests ──────────────────────────────────────────────────
	//
	// timestamps() is now portable: it emits `CURRENT_TIMESTAMP` (valid on every
	// dialect) instead of the Postgres-only `NOW()`. id() still emits the
	// Postgres-only `gen_random_uuid()` and remains PINNED as broken below until
	// UUID generation is made dialect-aware.

	it("timestamps() emits portable CURRENT_TIMESTAMP on sqlite (Story 48.2 AC5, fixed)", () => {
		const builder = new TableBuilder("products");
		builder.timestamps();
		const sql = builder.toStatements(sqlite).join("\n");
		// SQLite understands CURRENT_TIMESTAMP — the migration runs everywhere.
		expect(sql).toMatch(
			/"created_at" TEXT NOT NULL DEFAULT \(?CURRENT_TIMESTAMP\)?/,
		);
		expect(sql).toMatch(
			/"updated_at" TEXT NOT NULL DEFAULT \(?CURRENT_TIMESTAMP\)?/,
		);
	});

	it("PIN: id() emits Postgres-only gen_random_uuid() on sqlite (broken — Story 48.2 AC5)", () => {
		const builder = new TableBuilder("products");
		builder.id();
		const sql = builder.toStatements(sqlite).join("\n");
		// SQLite has no gen_random_uuid() — the migration crashes at runtime.
		expect(sql).toMatch(
			/"id" TEXT PRIMARY KEY DEFAULT \(?gen_random_uuid\(\)\)?/,
		);
	});

	it("PIN: id() emits Postgres-only gen_random_uuid() on mysql (broken — Story 48.2 AC5)", () => {
		const mysql = "mysql" as const;
		const builder = new TableBuilder("products");
		builder.id();
		const sql = builder.toStatements(mysql).join("\n");
		// MySQL has no gen_random_uuid() — UUID() exists but the helper hard-codes
		// gen_random_uuid(), so the migration fails at runtime on MySQL too.
		expect(sql).toMatch(
			/`id` (?:CHAR\(36\)|VARCHAR\(36\)) PRIMARY KEY DEFAULT \(?gen_random_uuid\(\)\)?/,
		);
	});

	it("supports foreign key references", () => {
		const builder = new TableBuilder("order_items");
		builder.uuid("order_id").notNullable().references("orders", "id");
		const sql = builder.toStatements(pg).join("\n");
		expect(sql).toContain('REFERENCES "orders"("id")');
	});

	it("supports the Lucid dotted references('table.column') shorthand", () => {
		const builder = new TableBuilder("order_items");
		builder.uuid("order_id").notNullable().references("orders.id");
		const sql = builder.toStatements(pg).join("\n");
		expect(sql).toContain('REFERENCES "orders"("id")');
	});

	it("supports Lucid's references(column).inTable(table)", () => {
		const builder = new TableBuilder("posts");
		builder
			.uuid("author_id")
			.references("uid")
			.inTable("users")
			.onDelete("CASCADE");
		const sql = builder.toStatements(pg).join("\n");
		expect(sql).toContain('REFERENCES "users"("uid") ON DELETE CASCADE');
	});

	it("inTable() replaces only the table once the column is explicit", () => {
		const builder = new TableBuilder("posts");
		builder.uuid("author_id").references("old", "uid").inTable("users");
		builder.uuid("editor_id").references("old.uid").inTable("users");
		const sql = builder.toStatements(pg).join("\n");
		expect(sql.match(/REFERENCES "users"\("uid"\)/g)).toHaveLength(2);
	});

	it("refuses inTable() without references(), which would drop the key", () => {
		const builder = new TableBuilder("posts");
		expect(() => builder.uuid("author_id").inTable("users")).toThrow(
			/references\(\) before inTable\(\)/,
		);
	});

	it("dropTable is strict; dropTableIfExists adds IF EXISTS (Lucid)", () => {
		const strict = new Schema(pg);
		strict.dropTable("orders");
		expect(strict.toSQL().join("")).toBe('DROP TABLE "orders";');

		const soft = new Schema(pg);
		soft.dropTableIfExists("orders");
		expect(soft.toSQL().join("")).toBe('DROP TABLE IF EXISTS "orders";');
	});

	it("createSchema / dropSchema (Lucid/Knex, Postgres)", () => {
		const s = new Schema(pg);
		s.createSchemaIfNotExists("reporting");
		s.dropSchema("old", true);
		expect(s.toSQL()).toEqual([
			'CREATE SCHEMA IF NOT EXISTS "reporting";',
			'DROP SCHEMA "old" CASCADE;',
		]);
	});

	it("schema DDL is rejected on SQLite (no schemas)", () => {
		expect(() => new Schema(sqlite).createSchema("x")).toThrow(/schema/i);
	});

	it("createTableLike copies a table's structure per dialect (Lucid/Knex)", () => {
		expect(new Schema(pg).createTableLike("copy", "orig").toSQL()).toEqual([
			'CREATE TABLE "copy" (LIKE "orig" INCLUDING ALL);',
		]);
		expect(new Schema(sqlite).createTableLike("copy", "orig").toSQL()).toEqual([
			'CREATE TABLE "copy" AS SELECT * FROM "orig" WHERE 0;',
		]);
	});

	it("alterView renames view columns on Postgres, rejects elsewhere (Lucid)", () => {
		const s = new Schema(pg);
		s.alterView("active_users", (view) => {
			view.column("id").rename("user_id");
		});
		expect(s.toSQL()).toEqual([
			'ALTER VIEW "active_users" RENAME COLUMN "id" TO "user_id";',
		]);
		expect(() =>
			new Schema(sqlite).alterView("v", (view) => {
				view.column("a").rename("b");
			}),
		).toThrow(/ALTER VIEW/i);
	});

	it("createTableLike accepts a callback to add columns (Lucid)", () => {
		const sql = new Schema(pg)
			.createTableLike("copy", "orig", (t) => {
				t.string("extra");
			})
			.toSQL();
		expect(sql[0]).toBe('CREATE TABLE "copy" (LIKE "orig" INCLUDING ALL);');
		expect(sql[1]).toContain('ALTER TABLE "copy"');
		expect(sql[1]).toContain('"extra"');
	});

	it("renameView / refreshMaterializedView / dropViewIfExists (Lucid, Postgres)", () => {
		expect(new Schema(pg).renameView("v1", "v2").toSQL()).toEqual([
			'ALTER VIEW "v1" RENAME TO "v2";',
		]);
		expect(
			new Schema(pg).refreshMaterializedView("stats", true).toSQL(),
		).toEqual(['REFRESH MATERIALIZED VIEW CONCURRENTLY "stats";']);
		expect(new Schema(pg).dropViewIfExists("v").toSQL()).toEqual([
			'DROP VIEW IF EXISTS "v";',
		]);
		expect(new Schema(pg).dropView("v").toSQL()).toEqual(['DROP VIEW "v";']);
	});

	it("supports unique constraint", () => {
		const builder = new TableBuilder("users");
		builder.string("email").unique().notNullable();
		const sql = builder.toStatements(pg).join("\n");
		expect(sql).toContain("NOT NULL UNIQUE");
	});

	it("supports all column types", () => {
		const builder = new TableBuilder("test");
		// One statement per column: a column method hands back that column's
		// builder, as in Knex — it does not chain into the next column.
		builder.uuid("a");
		builder.string("b");
		builder.text("c");
		builder.integer("d");
		builder.bigInteger("e");
		builder.decimal("f");
		builder.boolean("g");
		builder.date("h");
		builder.timestamp("i");
		builder.json("j");
		builder.binary("k");
		expect(builder.getColumns()).toHaveLength(11);
	});

	it("tells the table comment from a column comment by the receiver, as Knex does", () => {
		// Knex has comment() on BOTH builders and distinguishes them by what you
		// call it on. atlas used to flatten column modifiers onto the table, so
		// `table.comment()` silently commented the last column instead.
		const schema = new Schema(pg);
		schema.createTable("people", (t) => {
			t.string("email").comment("the login");
			t.comment("everyone we know");
		});
		const sql = schema.toSQL().join("");

		expect(sql).toContain(`COMMENT ON COLUMN "people"."email" IS 'the login'`);
		expect(sql).toContain(`COMMENT ON TABLE "people" IS 'everyone we know'`);
	});

	it("renders json as JSON and jsonb as JSONB on Postgres, as Lucid does", () => {
		// The two Postgres types are NOT interchangeable — jsonb drops key order
		// and duplicate keys. Mapping `json()` to JSONB meant a migration moved
		// over from an app produced a different column than it did there.
		const schema = new Schema(pg);
		schema.createTable("docs", (table) => {
			table.json("plain");
			table.jsonb("binary");
		});
		const sql = schema.toSQL().join("");

		expect(sql).toContain('"plain" JSON');
		expect(sql).toContain('"binary" JSONB');
	});

	it("keeps both spellings on the dialects that have one JSON type", () => {
		for (const dialect of [sqlite, "mysql"] as const) {
			const schema = new Schema(dialect);
			schema.createTable("docs", (table) => {
				table.json("plain");
				table.jsonb("binary");
			});
			const sql = schema.toSQL().join("");
			// SQLite stores JSON as TEXT, MySQL has a single JSON type.
			expect(sql).toContain(dialect === sqlite ? "TEXT" : "JSON");
		}
	});
});

describe("atlas > Schema > executes against real SQLite", () => {
	it("creates a table that actually exists in SQLite", async () => {
		const schema = new Schema("sqlite");
		schema.createTable("orders", (table) => {
			table.integer("id").primary();
			table.string("status").notNullable();
			table.decimal("total");
		});

		for (const sql of schema.toSQL()) {
			await adapter.execute(sql);
		}

		const tables = await db.query(
			"SELECT name FROM sqlite_master WHERE type='table' AND name='orders'",
		);
		expect(tables).toHaveLength(1);

		const info = await db.query("PRAGMA table_info('orders')");
		const colNames = info.map((c) => c.name);
		expect(colNames).toContain("id");
		expect(colNames).toContain("status");
		expect(colNames).toContain("total");
	});

	it("drops a table from SQLite", async () => {
		await db.execute("CREATE TABLE old_table (id INTEGER)");
		let tables = await db.query(
			"SELECT name FROM sqlite_master WHERE type='table' AND name='old_table'",
		);
		expect(tables).toHaveLength(1);

		const schema = new Schema("sqlite");
		schema.dropTable("old_table");
		for (const sql of schema.toSQL()) {
			await adapter.execute(sql);
		}

		tables = await db.query(
			"SELECT name FROM sqlite_master WHERE type='table' AND name='old_table'",
		);
		expect(tables).toHaveLength(0);
	});

	it("inserts and queries data after CREATE TABLE", async () => {
		const schema = new Schema("sqlite");
		schema.createTable("users", (table) => {
			table.integer("id").primary();
			table.string("name").notNullable();
			table.string("email").unique().notNullable();
		});

		for (const sql of schema.toSQL()) {
			await adapter.execute(sql);
		}

		await db.execute(
			"INSERT INTO users (id, name, email) VALUES (1, 'Kaen', 'kaen@c9up.com')",
		);
		await db.execute(
			"INSERT INTO users (id, name, email) VALUES (2, 'Alice', 'alice@test.com')",
		);

		const rows = await db.query("SELECT * FROM users ORDER BY id");
		expect(rows).toHaveLength(2);
		expect(first(rows).name).toBe("Kaen");
		expect(at(rows, 1).email).toBe("alice@test.com");
	});
});

describe("atlas > Migration > real SQLite execution", () => {
	it("migration creates and drops table", async () => {
		class CreateOrders extends Migration {
			up() {
				this.schema.createTable("orders", (table) => {
					table.integer("id").primary();
					table.string("status", 50).notNullable();
					table.decimal("total", 10, 2).notNullable();
				});
			}
			down() {
				this.schema.dropTable("orders");
			}
		}

		const migration = new CreateOrders("sqlite");

		for (const sql of await migration.getUpSQL()) {
			await adapter.execute(sql);
		}

		let tables = await db.query(
			"SELECT name FROM sqlite_master WHERE type='table' AND name='orders'",
		);
		expect(tables).toHaveLength(1);

		for (const sql of await migration.getDownSQL()) {
			await adapter.execute(sql);
		}

		tables = await db.query(
			"SELECT name FROM sqlite_master WHERE type='table' AND name='orders'",
		);
		expect(tables).toHaveLength(0);
	});
});

describe("atlas > QueryBuilder > executes against real SQLite", () => {
	it("generated SQL is valid and executable", async () => {
		await db.execute(
			"CREATE TABLE orders (id INTEGER PRIMARY KEY, status TEXT, total REAL, created_at TEXT)",
		);
		await db.execute(
			"INSERT INTO orders VALUES (1, 'active', 42.50, '2026-03-31')",
		);
		await db.execute(
			"INSERT INTO orders VALUES (2, 'pending', 10.00, '2026-03-30')",
		);
		await db.execute(
			"INSERT INTO orders VALUES (3, 'active', 100.00, '2026-03-29')",
		);

		const { QueryBuilder } = await import("../../src/query/QueryBuilder.js");
		const { sql, params } = new QueryBuilder("orders")
			.where("status", "active")
			.orderBy("total", "desc")
			.toSQL();

		// Replace $N with ? for SQLite
		let sqliteSQL = sql;
		for (let i = params.length; i >= 1; i--) {
			sqliteSQL = sqliteSQL.replace(`$${i}`, "?");
		}

		const rows = await db.queryWithParams(sqliteSQL, params);
		expect(rows).toHaveLength(2);
		expect(first(rows).total).toBe(100.0);
		expect(at(rows, 1).total).toBe(42.5);
	});
});
