/**
 * `db:create` / `db:drop` against a real PostgreSQL and a real MySQL.
 *
 * The database each test creates is named after the run, so it cannot be one
 * the server already holds; it is dropped again whatever the outcome. The
 * name carries a `-`, which only a quoted identifier accepts.
 *
 *   ATLAS_TEST_PG_URL=postgres://postgres:secret@localhost:5432/postgres \
 *   ATLAS_TEST_MYSQL_URL=mysql://root:secret@localhost:3306/mysql \
 *     vitest run tests/integration/db-create-drop-server.test.ts
 */
import * as fsp from "node:fs/promises";
import * as os from "node:os";
import * as path from "node:path";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
	type AsyncDatabaseConnection,
	createNapiConnection,
} from "../../src/adapters/NapiDbAdapter.js";
import {
	dbCreateCommand,
	dbDropCommand,
} from "../../src/console/databaseCommands.js";
import { forgetProjectConfig } from "../../src/console/projectConfig.js";
import { runCommand } from "../helpers/runCommand.js";

const SERVERS = [
	{
		dialect: "postgres",
		base: process.env.ATLAS_TEST_PG_URL ?? "",
		exists: "SELECT 1 AS present FROM pg_database WHERE datname = $1",
	},
	{
		dialect: "mysql",
		base: process.env.ATLAS_TEST_MYSQL_URL ?? "",
		exists:
			"SELECT 1 AS present FROM information_schema.schemata WHERE schema_name = ?",
	},
];

/** The base URL pointed at another database on the same server. */
function urlFor(base: string, database: string): string {
	const url = new URL(base);
	url.pathname = `/${database}`;
	return url.href;
}

for (const server of SERVERS) {
	const describeServer = server.base ? describe : describe.skip;

	describeServer(`atlas > db:create / db:drop on ${server.dialect}`, () => {
		let cwd: string;
		let tmpDir: string;
		let name: string;
		let admin: AsyncDatabaseConnection;
		let logs: string[];
		const savedEnv = process.env.NODE_ENV;

		async function present(): Promise<boolean> {
			return (await admin.query(server.exists, [name])).length > 0;
		}

		beforeEach(async () => {
			name = `atlas_dbcmd-${process.pid}-${Date.now()}`;
			admin = await createNapiConnection(server.base, 1, 1);
			cwd = process.cwd();
			tmpDir = await fsp.mkdtemp(path.join(os.tmpdir(), "atlas-dbserver-"));
			await fsp.mkdir(path.join(tmpDir, "config"));
			await fsp.writeFile(
				path.join(tmpDir, "config", "database.ts"),
				`export default {
  connection: 'app',
  connections: { app: { url: ${JSON.stringify(urlFor(server.base, name))} } },
}
`,
			);
			process.chdir(tmpDir);
			forgetProjectConfig();
			process.exitCode = 0;
			logs = [];
			vi.spyOn(console, "log").mockImplementation((line: unknown) => {
				logs.push(String(line));
			});
		});

		afterEach(async () => {
			vi.restoreAllMocks();
			if (savedEnv === undefined) delete process.env.NODE_ENV;
			else process.env.NODE_ENV = savedEnv;
			const quote = server.dialect === "postgres" ? '"' : "`";
			await admin.execute(`DROP DATABASE IF EXISTS ${quote}${name}${quote}`);
			await admin.close();
			process.chdir(cwd);
			forgetProjectConfig();
			await fsp.rm(tmpDir, { recursive: true, force: true });
			process.exitCode = 0;
		});

		it("creates a database that did not exist, and the app can open it", async () => {
			expect(await present()).toBe(false);
			await runCommand(dbCreateCommand());
			expect(await present()).toBe(true);

			const opened = await createNapiConnection(
				urlFor(server.base, name),
				1,
				1,
			);
			await opened.execute("CREATE TABLE probe (id INT)");
			await opened.close();

			await runCommand(dbCreateCommand());
			expect(logs).toEqual([
				`Created database "${name}"`,
				`Database "${name}" already exists`,
			]);
			expect(process.exitCode).toBe(0);
		});

		it("drops it, then says it is gone", async () => {
			await runCommand(dbCreateCommand());
			await runCommand(dbDropCommand());
			expect(await present()).toBe(false);
			await runCommand(dbDropCommand());
			expect(logs.slice(1)).toEqual([
				`Dropped database "${name}"`,
				`Database "${name}" does not exist`,
			]);
		});

		it("keeps it in production when the operator declines", async () => {
			await runCommand(dbCreateCommand());
			process.env.NODE_ENV = "production";
			const asked: string[] = [];
			await runCommand(dbDropCommand(), {
				prompt: {
					async confirm(message: string) {
						asked.push(message);
						return false;
					},
				},
			});
			expect(asked).toHaveLength(1);
			expect(await present()).toBe(true);
		});
	});
}
