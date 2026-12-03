/**
 * `make:outbox-migration` writes the migration of the outbox tables into the
 * app. The file is run against a real PostgreSQL in `outbox-pg.test.ts`; here
 * the command itself is run and the file on disk is checked.
 */
import * as fsp from "node:fs/promises";
import * as os from "node:os";
import * as path from "node:path";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { makeOutboxMigrationCommand } from "../../src/console/migrationCommands.js";
import { runCommand } from "../helpers/runCommand.js";

let tmpDir: string;

beforeEach(async () => {
	tmpDir = await fsp.mkdtemp(path.join(os.tmpdir(), "atlas-outbox-make-"));
	process.exitCode = 0;
});

afterEach(async () => {
	await fsp.rm(tmpDir, { recursive: true, force: true });
	process.exitCode = 0;
});

async function writtenFile(): Promise<{ name: string; body: string }> {
	const files = await fsp.readdir(tmpDir);
	expect(files).toHaveLength(1);
	const name = files[0] ?? "";
	return { name, body: await fsp.readFile(path.join(tmpDir, name), "utf8") };
}

describe("make:outbox-migration", () => {
	it("writes a timestamped migration creating both tables, without a tenant column", async () => {
		await runCommand(makeOutboxMigrationCommand({ migrationsDir: tmpDir }), {});

		const { name, body } = await writtenFile();
		expect(name).toMatch(/^\d+_create_outbox_tables\.ts$/);
		expect(body).toContain("import { Migration } from '@c9up/atlas'");
		expect(body).toContain("this.schema.createTable('outbox'");
		expect(body).toContain("this.schema.createTable('event_deliveries'");
		expect(body).toContain("table.primary(['subscriber', 'event_id'])");
		expect(body).not.toContain("tenant_id");
		// down() drops the guard's table first, then the outbox.
		expect(body.indexOf("dropTable('event_deliveries')")).toBeLessThan(
			body.indexOf("dropTable('outbox')"),
		);
	});

	it("adds the nullable tenant column and its index with --tenant", async () => {
		await runCommand(makeOutboxMigrationCommand({ migrationsDir: tmpDir }), {
			tenant: true,
		});

		const { body } = await writtenFile();
		expect(body).toContain("table.string('tenant_id', 255).nullable()");
		expect(body).toContain("table.index('tenant_id')");
	});

	it("declares --tenant as a boolean flag", () => {
		const Command = makeOutboxMigrationCommand({ migrationsDir: tmpDir });
		expect(Command.commandName).toBe("make:outbox-migration");
		expect(Command.flags?.find((f) => f.flagName === "tenant")?.type).toBe(
			"boolean",
		);
	});
});
