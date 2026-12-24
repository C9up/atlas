/**
 * `@c9up/atlas/orbit` — a local SQLite database in an `@c9up/orbit` app:
 *
 *     import { openDatabase } from "@c9up/atlas/orbit";
 *     await openDatabase("app.db", {
 *       migrations: { "001_notes": CreateNotes },
 *     });
 *     await Note.create({ text: "…" });
 *
 * Only for an app bundled with the `react-native` condition, as ream's and
 * orbit's bundlers do. Models, repositories and `db` come from `orm` and
 * `services/db`, as on Node.
 */

import {
	type AsyncDatabaseConnection,
	createNapiConnection,
} from "./adapters/NapiDbAdapter.js";
import { exclusively } from "./engines.rn.js";
import { setAtlasDialect } from "./query/native.js";
import type { MigrationClass } from "./schema/Migration.js";
import { MigrationRunner } from "./schema/MigrationRunner.js";
import { setDb } from "./services/db.js";

export type { MigrationClass } from "./schema/Migration.js";

export interface OpenDatabaseOptions {
	/**
	 * The migrations by name, run in the order of their names. The database
	 * keeps the names of those it ran: never rename one.
	 */
	migrations?: Readonly<Record<string, MigrationClass>>;
	/**
	 * Whether models and the `db` service use this database, as they do unless
	 * told otherwise. A second one is for the repositories it is given to.
	 */
	default?: boolean;
	pragmas?: Record<string, string | number>;
}

/**
 * Open the database `name` in the app's data folder, made if need be, and run
 * the migrations it has not run. `:memory:` is one that goes with the app.
 */
export async function openDatabase(
	name: string,
	options: OpenDatabaseOptions = {},
): Promise<AsyncDatabaseConnection> {
	const { migrations, pragmas } = options;
	const connection = await createNapiConnection(
		`sqlite:${name}`,
		undefined,
		undefined,
		pragmas,
	);
	try {
		if (migrations !== undefined) {
			const runner = new MigrationRunner(connection, {
				migrations,
				disableLocks: true,
			});
			await exclusively(name, () => runner.migrate());
		}
	} catch (error) {
		await connection.close();
		throw error;
	}
	if (options.default !== false) {
		setAtlasDialect("sqlite");
		setDb(connection);
	}
	return connection;
}
