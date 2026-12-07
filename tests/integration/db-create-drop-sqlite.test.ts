/**
 * `db:create` / `db:drop` on a SQLite connection, in a throwaway project.
 *
 * The commands read the connection from `config/database.ts` without booting
 * the application: a booted atlas has already opened every pool, so the
 * database `db:create` should create would have failed the boot first.
 */
import * as fsp from "node:fs/promises";
import * as os from "node:os";
import * as path from "node:path";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
	dbCreateCommand,
	dbDropCommand,
} from "../../src/console/databaseCommands.js";
import { getCommand, getMetaData } from "../../src/console/index.js";
import { forgetProjectConfig } from "../../src/console/projectConfig.js";
import { DatabaseAdministrator } from "../../src/schema/DatabaseAdministrator.js";
import { runCommand } from "../helpers/runCommand.js";

const DROP_QUESTION =
	"You are in production environment. Want to continue dropping the database?";

let cwd: string;
let tmpDir: string;
let logs: string[];
let errors: string[];
const saved = {
	NODE_ENV: process.env.NODE_ENV,
	REAM_ENV: process.env.REAM_ENV,
};

async function writeConfig(contents: string): Promise<void> {
	await fsp.mkdir(path.join(tmpDir, "config"), { recursive: true });
	await fsp.writeFile(path.join(tmpDir, "config", "database.ts"), contents);
}

const TWO_FILES = `export default {
  connection: 'main',
  connections: {
    main: { url: 'sqlite:storage/main.db' },
    other: { connection: 'sqlite:storage/other.db' },
  },
}
`;

async function exists(file: string): Promise<boolean> {
	return fsp.access(path.join(tmpDir, file)).then(
		() => true,
		() => false,
	);
}

function prompt(answer: boolean): {
	asked: string[];
	confirm(message: string): Promise<boolean>;
} {
	const asked: string[] = [];
	return {
		asked,
		async confirm(message: string) {
			asked.push(message);
			return answer;
		},
	};
}

beforeEach(async () => {
	cwd = process.cwd();
	tmpDir = await fsp.mkdtemp(path.join(os.tmpdir(), "atlas-dbcreate-"));
	process.chdir(tmpDir);
	forgetProjectConfig();
	delete process.env.NODE_ENV;
	delete process.env.REAM_ENV;
	process.exitCode = 0;
	logs = [];
	errors = [];
	vi.spyOn(console, "log").mockImplementation((line: unknown) => {
		logs.push(String(line));
	});
	vi.spyOn(console, "error").mockImplementation((line: unknown) => {
		errors.push(String(line));
	});
});

afterEach(async () => {
	vi.restoreAllMocks();
	process.chdir(cwd);
	forgetProjectConfig();
	for (const [key, value] of Object.entries(saved)) {
		if (value === undefined) delete process.env[key];
		else process.env[key] = value;
	}
	await fsp.rm(tmpDir, { recursive: true, force: true });
	process.exitCode = 0;
});

describe("atlas > db:create / db:drop on SQLite", () => {
	it("ships both commands in the loader, without booting the app", async () => {
		const metadata = await getMetaData();
		for (const name of ["db:create", "db:drop"]) {
			const entry = metadata.find((m) => m.commandName === name);
			expect(entry?.options).toEqual({ startApp: false });
			expect(entry?.flags).toContainEqual(
				expect.objectContaining({ flagName: "connection", alias: ["c"] }),
			);
			if (entry) expect((await getCommand(entry))?.commandName).toBe(name);
		}
		const drop = metadata.find((m) => m.commandName === "db:drop");
		expect(drop?.flags).toContainEqual(
			expect.objectContaining({ flagName: "force" }),
		);
	});

	it("creates the default connection's file and its directory, once", async () => {
		await writeConfig(TWO_FILES);
		await runCommand(dbCreateCommand());
		expect(await exists("storage/main.db")).toBe(true);
		expect(await exists("storage/other.db")).toBe(false);
		await runCommand(dbCreateCommand());
		expect(logs).toEqual([
			'Created database "storage/main.db"',
			'Database "storage/main.db" already exists',
		]);
		expect(process.exitCode).toBe(0);
	});

	it("acts on the connection --connection names", async () => {
		await writeConfig(TWO_FILES);
		await runCommand(dbCreateCommand(), { connection: "other" });
		expect(await exists("storage/other.db")).toBe(true);
		expect(await exists("storage/main.db")).toBe(false);
		await runCommand(dbDropCommand(), { connection: "other" });
		expect(await exists("storage/other.db")).toBe(false);
	});

	it("drops the file with its write-ahead log, then says it is gone", async () => {
		await writeConfig(TWO_FILES);
		await runCommand(dbCreateCommand());
		await fsp.writeFile(path.join(tmpDir, "storage/main.db-wal"), "stale");
		await runCommand(dbDropCommand());
		expect(await exists("storage/main.db")).toBe(false);
		expect(await exists("storage/main.db-wal")).toBe(false);
		await runCommand(dbDropCommand());
		expect(logs.slice(1)).toEqual([
			'Dropped database "storage/main.db"',
			'Database "storage/main.db" does not exist',
		]);
	});

	it("reads the flat single-connection shape as `primary`", async () => {
		await writeConfig(`export default { url: 'sqlite:flat.db' }\n`);
		await runCommand(dbCreateCommand(), { connection: "primary" });
		expect(await exists("flat.db")).toBe(true);
	});

	it("refuses an unknown connection name with exit code 1", async () => {
		await writeConfig(TWO_FILES);
		await runCommand(dbCreateCommand(), { connection: "nope" });
		expect(errors).toEqual([
			'"nope" is not a valid connection name. Double check "config/database" file',
		]);
		expect(process.exitCode).toBe(1);
		expect(await exists("storage")).toBe(false);
	});

	it("says why when config/database.ts is missing", async () => {
		await runCommand(dbCreateCommand());
		expect(errors[0]).toMatch(/^\[atlas\] cannot read config\/database\.ts/);
		expect(process.exitCode).toBe(1);
	});

	describe("in production", () => {
		beforeEach(async () => {
			await writeConfig(TWO_FILES);
			await runCommand(dbCreateCommand());
			process.env.NODE_ENV = "production";
		});

		it("asks before dropping and keeps the database when declined", async () => {
			const declined = prompt(false);
			await runCommand(dbDropCommand(), { prompt: declined });
			expect(declined.asked).toEqual([DROP_QUESTION]);
			expect(await exists("storage/main.db")).toBe(true);
			expect(logs.at(-1)).toBe("Drop skipped: production consent not given");
		});

		it("keeps the database when there is no prompt to ask", async () => {
			await runCommand(dbDropCommand());
			expect(await exists("storage/main.db")).toBe(true);
		});

		it("drops when the operator agrees", async () => {
			const agreed = prompt(true);
			await runCommand(dbDropCommand(), { prompt: agreed });
			expect(agreed.asked).toEqual([DROP_QUESTION]);
			expect(await exists("storage/main.db")).toBe(false);
		});

		it("drops without asking under --force", async () => {
			const unused = prompt(false);
			await runCommand(dbDropCommand(), { force: true, prompt: unused });
			expect(unused.asked).toEqual([]);
			expect(await exists("storage/main.db")).toBe(false);
		});

		it("follows the application's inProduction over the environment", async () => {
			process.env.NODE_ENV = "development";
			const unused = prompt(false);
			await runCommand(dbDropCommand(), {
				app: { inProduction: true },
				prompt: unused,
			});
			expect(unused.asked).toEqual([DROP_QUESTION]);
			expect(await exists("storage/main.db")).toBe(true);
		});
	});
});

describe("atlas > DatabaseAdministrator refuses what it cannot handle", () => {
	it("refuses an in-memory SQLite database", () => {
		for (const url of ["sqlite::memory:", "sqlite://?mode=memory"]) {
			expect(() => new DatabaseAdministrator(url)).toThrow(
				expect.objectContaining({
					code: "E_ATLAS_UNSUPPORTED_DB_ADMINISTRATION",
				}),
			);
		}
	});

	it("names an unsupported scheme without echoing the credentials", () => {
		const url = "mssql://sa:hunter2@db.example:1433/app";
		let message = "";
		try {
			new DatabaseAdministrator(url);
		} catch (error) {
			expect(error).toMatchObject({
				code: "E_ATLAS_UNSUPPORTED_DB_ADMINISTRATION",
			});
			message = error instanceof Error ? error.message : "";
		}
		expect(message).toContain('"mssql:"');
		expect(message).not.toContain("hunter2");
	});

	it("refuses a server URL without a database name", () => {
		for (const url of [
			"postgres://u:p@127.0.0.1:1/",
			"mysql://u@127.0.0.1:1",
		]) {
			expect(() => new DatabaseAdministrator(url)).toThrow(
				expect.objectContaining({ code: "E_ATLAS_MISSING_DATABASE_NAME" }),
			);
		}
	});

	it("refuses a name outside the alphabet before writing it into DDL", () => {
		const names = [
			'x"; DROP DATABASE postgres; --',
			"x`; DROP DATABASE mysql; --",
			"a.b",
			"a b",
			"-leading-dash",
			"a".repeat(64),
			"caf%C3%A9",
		];
		for (const name of names) {
			for (const scheme of ["postgres", "mysql"]) {
				const url = `${scheme}://u:p@127.0.0.1:1/${encodeURIComponent(name)}`;
				expect(() => new DatabaseAdministrator(url)).toThrow(
					expect.objectContaining({ code: "E_ATLAS_INVALID_DATABASE_NAME" }),
				);
			}
		}
		expect(
			new DatabaseAdministrator("postgres://u@h/My_App-2").databaseName,
		).toBe("My_App-2");
	});

	it("takes PostgreSQL's ?dbname= over the path, as the driver does", () => {
		expect(
			new DatabaseAdministrator("postgres://u@h/ignored?dbname=real_db")
				.databaseName,
		).toBe("real_db");
		expect(
			() => new DatabaseAdministrator("postgres://u@h/ok?dbname=a;b"),
		).toThrow(
			expect.objectContaining({ code: "E_ATLAS_INVALID_DATABASE_NAME" }),
		);
	});
});
