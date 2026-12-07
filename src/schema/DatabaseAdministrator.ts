/**
 * Creating and dropping the database a connection points at, for `db:create`
 * and `db:drop`.
 *
 * Neither can go through the connection itself: the database to create does
 * not exist yet, and a database cannot be dropped over a session attached to
 * it. So PostgreSQL is reached through its `postgres` maintenance database,
 * MySQL through the server with no database selected, and a SQLite database is
 * a file on disk.
 *
 * `CREATE DATABASE` / `DROP DATABASE` take no bound parameter, so the name is
 * written into the statement. It is held to a strict alphabet before it is
 * quoted, and the existence check binds it as a parameter.
 */

import * as fsp from "node:fs/promises";
import * as path from "node:path";
import {
	type AsyncDatabaseConnection,
	type ConnectRetryOptions,
	createNapiConnection,
} from "../adapters/NapiDbAdapter.js";
import {
	E_ATLAS_INVALID_DATABASE_NAME,
	E_ATLAS_MISSING_DATABASE_NAME,
	E_ATLAS_UNSUPPORTED_DB_ADMINISTRATION,
} from "../errors.js";

/**
 * Letters, digits, `_` and `-`, at most 63 characters (PostgreSQL's limit,
 * one under MySQL's). No quote character, no dot, no slash, no whitespace.
 */
const DATABASE_NAME = /^[A-Za-z0-9_][A-Za-z0-9_-]{0,62}$/;

/** SQLite files that belong to a database beside the database file itself. */
const SQLITE_SIDECARS = ["-wal", "-shm", "-journal"];

type Target =
	| {
			kind: "server";
			dialect: "postgres" | "mysql";
			name: string;
			maintenanceUrl: string;
	  }
	| { kind: "file"; name: string; url: string };

export interface DatabaseAdministratorOptions {
	/** The connection's name, for the error messages. */
	connectionName?: string;
	/** The connection's own retry settings, used for the maintenance connection. */
	retry?: ConnectRetryOptions;
}

export class DatabaseAdministrator {
	readonly #target: Target;
	readonly #options: DatabaseAdministratorOptions;
	#maintenance: AsyncDatabaseConnection | undefined;

	/**
	 * @param url the connection's URL, as `config/database.ts` gives it
	 * @throws E_ATLAS_UNSUPPORTED_DB_ADMINISTRATION, E_ATLAS_MISSING_DATABASE_NAME
	 *   or E_ATLAS_INVALID_DATABASE_NAME, before anything is opened
	 */
	constructor(url: string, options: DatabaseAdministratorOptions = {}) {
		this.#options = options;
		this.#target = resolveTarget(url, options.connectionName ?? "default");
	}

	/** The database's name: the file path for SQLite. */
	get databaseName(): string {
		return this.#target.name;
	}

	async databaseExists(): Promise<boolean> {
		const target = this.#target;
		if (target.kind === "file") return fileExists(target.name);
		const connection = await this.#connect(target.maintenanceUrl);
		const sql =
			target.dialect === "postgres"
				? "SELECT 1 AS present FROM pg_database WHERE datname = $1"
				: "SELECT 1 AS present FROM information_schema.schemata WHERE schema_name = ?";
		const rows = await connection.query(sql, [target.name]);
		return rows.length > 0;
	}

	async createDatabase(): Promise<void> {
		const target = this.#target;
		if (target.kind === "file") {
			// sqlx creates a missing database file, not a missing directory.
			await fsp.mkdir(path.dirname(path.resolve(target.name)), {
				recursive: true,
			});
			const file = await createNapiConnection(target.url, 1, 1);
			await file.close();
			return;
		}
		const connection = await this.#connect(target.maintenanceUrl);
		await connection.execute(`CREATE DATABASE ${quoted(target)}`);
	}

	async dropDatabase(): Promise<void> {
		const target = this.#target;
		if (target.kind === "file") {
			await fsp.rm(target.name, { force: true });
			// A write-ahead log left beside a new database of the same name would
			// be replayed into it.
			for (const suffix of SQLITE_SIDECARS) {
				await fsp.rm(`${target.name}${suffix}`, { force: true });
			}
			return;
		}
		const connection = await this.#connect(target.maintenanceUrl);
		await connection.execute(`DROP DATABASE ${quoted(target)}`);
	}

	/** Close the maintenance connection, if one was opened. */
	async disconnect(): Promise<void> {
		const connection = this.#maintenance;
		this.#maintenance = undefined;
		await connection?.close();
	}

	async #connect(url: string): Promise<AsyncDatabaseConnection> {
		if (this.#maintenance === undefined) {
			this.#maintenance = await createNapiConnection(
				url,
				1,
				1,
				undefined,
				this.#options.retry,
				{ connectionName: this.#options.connectionName },
			);
		}
		return this.#maintenance;
	}
}

/** The name, quoted for the dialect. The alphabet already excludes quotes. */
function quoted(target: { dialect: "postgres" | "mysql"; name: string }) {
	return target.dialect === "postgres"
		? `"${target.name}"`
		: `\`${target.name}\``;
}

function resolveTarget(url: string, connectionName: string): Target {
	if (url.startsWith("sqlite:")) return sqliteTarget(url, connectionName);
	const dialect =
		url.startsWith("postgres://") || url.startsWith("postgresql://")
			? "postgres"
			: url.startsWith("mysql://") || url.startsWith("mariadb://")
				? "mysql"
				: undefined;
	if (dialect === undefined) {
		// The scheme only: the rest of a URL can carry a password.
		const scheme = /^[A-Za-z][A-Za-z0-9+.-]*:/.exec(url)?.[0] ?? "(none)";
		throw new E_ATLAS_UNSUPPORTED_DB_ADMINISTRATION([
			`Cannot create or drop a database when using the "${scheme}" scheme (connection "${connectionName}"): db:create and db:drop handle postgres://, mysql:// and sqlite: URLs`,
		]);
	}

	let parsed: URL;
	try {
		parsed = new URL(url);
	} catch {
		throw new E_ATLAS_UNSUPPORTED_DB_ADMINISTRATION([
			`Cannot create or drop a database: the URL of connection "${connectionName}" does not parse`,
		]);
	}
	// sqlx reads `?dbname=` before the path, so the name is taken the same way.
	const fromQuery =
		dialect === "postgres" ? parsed.searchParams.get("dbname") : null;
	const name = fromQuery ?? decode(parsed.pathname.slice(1), connectionName);
	if (name === "") {
		throw new E_ATLAS_MISSING_DATABASE_NAME([
			`Cannot resolve database name from the "${connectionName}" connection config`,
		]);
	}
	if (!DATABASE_NAME.test(name)) {
		throw new E_ATLAS_INVALID_DATABASE_NAME([
			`Cannot create or drop database ${JSON.stringify(name)} (connection "${connectionName}"): a database name is letters, digits, "_" and "-", 63 characters at most`,
		]);
	}

	parsed.searchParams.delete("dbname");
	parsed.pathname = dialect === "postgres" ? "/postgres" : "";
	return { kind: "server", dialect, name, maintenanceUrl: parsed.href };
}

function sqliteTarget(url: string, connectionName: string): Target {
	const rest = url.startsWith("sqlite://")
		? url.slice("sqlite://".length)
		: url.slice("sqlite:".length);
	const [file = "", query = ""] = rest.split("?", 2);
	if (
		file === ":memory:" ||
		new URLSearchParams(query).get("mode") === "memory"
	) {
		throw new E_ATLAS_UNSUPPORTED_DB_ADMINISTRATION([
			`Cannot create or drop the in-memory SQLite database of connection "${connectionName}"`,
		]);
	}
	// sqlx percent-decodes the file name; so does this.
	const name = decode(file, connectionName);
	if (name === "") {
		throw new E_ATLAS_MISSING_DATABASE_NAME([
			`Cannot resolve database name from the "${connectionName}" connection config`,
		]);
	}
	return { kind: "file", name, url };
}

function decode(value: string, connectionName: string): string {
	try {
		return decodeURIComponent(value);
	} catch {
		throw new E_ATLAS_INVALID_DATABASE_NAME([
			`Cannot create or drop the database of connection "${connectionName}": its name is not valid percent-encoding`,
		]);
	}
}

async function fileExists(file: string): Promise<boolean> {
	try {
		await fsp.access(file);
		return true;
	} catch {
		return false;
	}
}
