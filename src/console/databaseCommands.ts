/**
 * `db:create` and `db:drop` — create or drop the database a connection points
 * at, on PostgreSQL, MySQL and SQLite.
 *
 * Unlike Lucid's, these do not boot the application (`startApp: false`).
 * `AtlasProvider.boot()` opens every connection's pool before any command
 * runs, so a database that does not exist yet fails the boot before
 * `db:create` could create it, and a booted application holds a session on the
 * database `db:drop` is about to drop. Knex connects lazily, which is why Lucid
 * can boot first. The connection is read from `config/database.ts` instead, as
 * the `make:*` commands read it, and only the maintenance connection the
 * command needs is opened.
 */

import { DatabaseAdministrator } from "../schema/DatabaseAdministrator.js";
import { type AtlasCommandClass, flag } from "./contract.js";
import {
	forceFlag,
	inProduction,
	takeProductionConsent,
} from "./migrationCommands.js";
import {
	connectionFromConfig,
	type DatabaseConfigModule,
	type ProjectConnection,
	projectDatabaseConfig,
} from "./projectConfig.js";

const DROP_CONSENT =
	"You are in production environment. Want to continue dropping the database?";

const connectionFlag = () =>
	flag("connection", "string", {
		description: "Define a custom database connection",
		alias: ["c"],
	});

/** `db:create` — create the database of the given connection. */
export function dbCreateCommand(): AtlasCommandClass {
	return class DbCreate {
		static commandName = "db:create";
		static description = "Create the database of the given connection";
		static options = { startApp: false };
		static flags = [connectionFlag()];

		declare connection?: string;

		async run(): Promise<void> {
			const config = await readConfig();
			if (config === undefined) return;
			const connection = pickConnection(config, this.connection);
			if (connection === undefined) return;

			const administrator = administratorFor(connection);
			try {
				const name = administrator.databaseName;
				if (await administrator.databaseExists()) {
					console.log(`Database "${name}" already exists`);
					return;
				}
				await administrator.createDatabase();
				console.log(`Created database "${name}"`);
			} finally {
				await administrator.disconnect();
			}
		}
	};
}

/**
 * `db:drop` — drop the database of the given connection. In production it
 * asks first, unless `--force`; no prompt, or a cancelled one, is a "no".
 */
export function dbDropCommand(): AtlasCommandClass {
	return class DbDrop {
		static commandName = "db:drop";
		static description = "Drop the database of the given connection";
		static options = { startApp: false };
		static flags = [connectionFlag(), forceFlag()];

		declare connection?: string;
		declare force?: boolean;

		async run(): Promise<void> {
			// Read first: importing config/database.ts is what loads `.env`, and
			// the production check below reads the environment.
			const config = await readConfig();
			if (config === undefined) return;
			if (
				this.force !== true &&
				inProduction(this) &&
				!(await takeProductionConsent(this, DROP_CONSENT))
			) {
				console.log("Drop skipped: production consent not given");
				return;
			}
			const connection = pickConnection(config, this.connection);
			if (connection === undefined) return;

			const administrator = administratorFor(connection);
			try {
				const name = administrator.databaseName;
				if (!(await administrator.databaseExists())) {
					console.log(`Database "${name}" does not exist`);
					return;
				}
				await administrator.dropDatabase();
				console.log(`Dropped database "${name}"`);
			} finally {
				await administrator.disconnect();
			}
		}
	};
}

/** The project's config, or `undefined` after saying why it could not be read. */
async function readConfig(): Promise<DatabaseConfigModule | undefined> {
	const { config, problem } = await projectDatabaseConfig();
	if (config === null) {
		console.error(
			`[atlas] cannot read config/database.ts${problem ? `: ${problem}` : ""}`,
		);
		process.exitCode = 1;
		return undefined;
	}
	return config;
}

/** The connection to act on, or `undefined` after saying why there is none. */
function pickConnection(
	config: DatabaseConfigModule,
	name: string | undefined,
): ProjectConnection | undefined {
	const connection = connectionFromConfig(config, name);
	if (!("problem" in connection)) return connection;
	console.error(
		connection.problem === "unknown-name"
			? `"${connection.name}" is not a valid connection name. Double check "config/database" file`
			: `[atlas] ${connection.message}`,
	);
	process.exitCode = 1;
	return undefined;
}

function administratorFor(
	connection: ProjectConnection,
): DatabaseAdministrator {
	const { settings } = connection;
	return new DatabaseAdministrator(connection.url, {
		connectionName: connection.name,
		retry: {
			retries: settings.connectRetries,
			backoffMs: settings.connectBackoffMs,
			timeoutMs: settings.connectTimeoutMs,
		},
	});
}
