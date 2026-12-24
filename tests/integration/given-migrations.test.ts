/** A runner given its migrations by name, as a bundled app does, reads no folder. */

import { describe, expect, it } from "vitest";
import { createNapiConnection } from "../../src/adapters/NapiDbAdapter.js";
import { E_MISSING_SCHEMA_FILES } from "../../src/errors.js";
import { Migration } from "../../src/schema/Migration.js";
import { MigrationRunner } from "../../src/schema/MigrationRunner.js";

function creating(table: string) {
	return class extends Migration {
		async up() {
			this.schema.createTable(table, (t) => {
				t.increments("id");
			});
		}
		async down() {
			this.schema.dropTable(table);
		}
	};
}

describe("atlas > MigrationRunner given its migrations", () => {
	it("runs them once in the order of their names, then rolls them back", async () => {
		const db = await createNapiConnection("sqlite::memory:", 1, 1);
		try {
			const first = { "002_b": creating("b"), "001_a": creating("a") };
			const runner = new MigrationRunner(db, { migrations: first });
			expect(await runner.migrate()).toEqual(["001_a", "002_b"]);
			expect(await runner.migrate()).toEqual([]);

			const more = { ...first, "003_c": creating("c") };
			const updated = new MigrationRunner(db, { migrations: more });
			expect((await updated.status()).map((m) => m.status)).toEqual([
				"applied",
				"applied",
				"pending",
			]);
			expect(await updated.migrate()).toEqual(["003_c"]);
			expect(await updated.rollback()).toEqual(["003_c"]);
			await expect(db.query("SELECT * FROM c")).rejects.toThrow();
			expect(await db.query("SELECT * FROM b")).toEqual([]);
		} finally {
			await db.close();
		}
	});

	it("sorts numbers as numbers with naturalSort", async () => {
		const db = await createNapiConnection("sqlite::memory:", 1, 1);
		try {
			const runner = new MigrationRunner(db, {
				migrations: { "10_b": creating("b"), "2_a": creating("a") },
				naturalSort: true,
			});
			expect(await runner.migrate()).toEqual(["2_a", "10_b"]);
		} finally {
			await db.close();
		}
	});

	it("refuses to roll back a migration it was not given", async () => {
		const db = await createNapiConnection("sqlite::memory:", 1, 1);
		try {
			await new MigrationRunner(db, {
				migrations: { "001_a": creating("a") },
			}).migrate();
			const without = new MigrationRunner(db, { migrations: {} });
			await expect(without.rollback()).rejects.toBeInstanceOf(
				E_MISSING_SCHEMA_FILES,
			);
		} finally {
			await db.close();
		}
	});
});
