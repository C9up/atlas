/**
 * Migration console commands — the Ream-idiomatic CLI for running, rolling back,
 * inspecting, and wiping migrations. Same shape and contract as
 * {@link schemaCheckCommand}: plain `{ name, description, run }` objects
 * registered in `reamrc.commands` and dispatched by the console kernel.
 *
 * Each command resolves the live connection from atlas's OWN service locator
 * (`getDb`), never importing `@c9up/ream`, and drives the already-tested
 * {@link MigrationRunner}. Atlas has no global config registry (Lucid parity —
 * you pass your own paths), so every factory takes the `migrationsDir`.
 *
 * @example
 *   // commands/migrate.ts
 *   import { migrationRunCommand } from '@c9up/atlas'
 *   export default migrationRunCommand({ migrationsDir: 'database/migrations' })
 *
 *   // reamrc.ts → commands: [() => import('./commands/migrate.js')]
 *   // run:  <console-entry> migration:run
 */

import * as fsp from "node:fs/promises";
import * as path from "node:path";
import type { AsyncDatabaseConnection } from "../adapters/NapiDbAdapter.js";
import { E_ATLAS_MIGRATION_INVALID } from "../errors.js";
import { outboxMigrationSource } from "../outbox/migration.js";
import {
	type DatabaseAdapter,
	MigrationRunner,
} from "../schema/MigrationRunner.js";
import { getDb } from "../services/db.js";
import { isProductionEnvironment } from "../utils/environment.js";
import { assertSafeName } from "../utils/safePath.js";
import { type AtlasCommandClass, argument, flag } from "./contract.js";
import { resolveDir } from "./projectConfig.js";
import {
	generateSchemaFile,
	type SchemaGenerateOptions,
} from "./schemaGenerateCommand.js";

export interface MigrationCommandOptions {
	/** Directory holding the numbered migration files. */
	migrationsDir: string;
	/**
	 * Sort migration files numerically (`2_x` before `10_x`). Adonis Lucid
	 * `migrations.naturalSort`. Defaults to `false`.
	 */
	naturalSort?: boolean;
	/**
	 * Run every migration outside a transaction. Adonis Lucid
	 * `migrations.disableTransactions`. A migration can also opt out with
	 * `static disableTransactions = true`. Defaults to `false`.
	 */
	disableTransactions?: boolean;
	/**
	 * Regenerate the schema file after a mutating migration command
	 * (run/rollback/reset/refresh/fresh) — Adonis Lucid's post-migration
	 * `schema:generate`. Off unless an `outputPath` is given; on by default once
	 * it is, unless `enabled: false`; suppress per-run with `--no-schema-generate`.
	 */
	schemaGeneration?: SchemaGenerateOptions;
	/**
	 * Default schema-dump path auto-loaded by `migration:run` / `migration:fresh`
	 * when the target DB has no applied migrations (Adonis Lucid bootstraps from
	 * the dump by default). Overridden per-run by `--schema-path`; a run never
	 * loads it once migrations exist.
	 */
	schemaPath?: string;
	/**
	 * Migration bookkeeping table — Adonis Lucid `migrations.tableName`. Must
	 * match what the application boots with: a command tracking migrations in a
	 * different table than the app would re-apply every migration it cannot see.
	 * Defaults to the runner's `"ream_migrations"`.
	 */
	tableName?: string;
	/**
	 * Refuse rollback/reset/refresh/fresh/wipe in production unless `--force`
	 * (Adonis Lucid `migrations.disableRollbacksInProduction`). On by default.
	 */
	disableRollbacksInProduction?: boolean;
}

/**
 * Adapt the shared singleton connection to the runner's {@link DatabaseAdapter}.
 * `close()` is intentionally a no-op — the console kernel owns the connection's
 * lifecycle, so a command must not tear down a connection other commands share.
 */
function toAdapter(conn: AsyncDatabaseConnection): DatabaseAdapter {
	return {
		execute: async (sql, params) => {
			await conn.execute(sql, params);
		},
		query: (sql, params) => conn.query(sql, params),
		runInTransaction: (batch) => conn.runInTransaction(batch),
		// Thread the connection's managed interactive transaction through so the
		// runner can make this.defer() atomic and restore MySQL FK checks.
		transaction: conn.transaction?.bind(conn),
		close: async () => {},
	};
}

/**
 * Resolve a runner from the live connection, or report and set a failing exit
 * code when no connection is registered (mirrors `schemaCheckCommand`).
 */
function resolveRunner(
	options: MigrationCommandOptions,
): MigrationRunner | undefined {
	const db = getDb();
	if (!db) {
		console.error(
			"[atlas] no database connection — is AtlasProvider registered?",
		);
		process.exitCode = 1;
		return undefined;
	}
	// Pass the connection's ACTUAL dialect — without it the runner defaults to
	// sqlite and emits SQLite SQL (lock table, FK handling, DDL) against a
	// Postgres/MySQL database.
	return new MigrationRunner(toAdapter(db), {
		migrationsDir: options.migrationsDir,
		dialect: db.dialect,
		naturalSort: options.naturalSort,
		disableTransactions: options.disableTransactions,
		// Without the table name the runner falls back to its default while the
		// application tracks migrations in the configured one — the command would
		// then see an empty history and re-apply everything.
		tableName: options.tableName,
		disableRollbacksInProduction: options.disableRollbacksInProduction,
	});
}

/** `migration:run` — apply every pending migration. */
export function migrationRunCommand(
	options: MigrationCommandOptions,
): AtlasCommandClass {
	return class MigrationRun {
		static commandName = "migration:run";
		static description =
			"Run all pending migrations (--schema-path to bootstrap from a dump)";
		static options = { startApp: true };
		static flags = [schemaPathOption(), forceFlag(), noSchemaGenerateFlag()];

		declare schemaPath?: string;
		declare force: boolean;
		declare noSchemaGenerate: boolean;

		async run(): Promise<void> {
			// Lucid `migration:run`: in production, migrate only with --force or
			// the operator's consent. A forward migration can drop or rewrite
			// data as surely as a rollback.
			if (inProduction(this) && this.force !== true) {
				if (!(await takeProductionConsent(this))) {
					console.log("Migrations skipped: production consent not given");
					return;
				}
			}
			const runner = resolveRunner(options);
			if (!runner) return;
			const ran = await runner.migrate({
				schemaPath: this.schemaPath ?? options.schemaPath,
			});
			console.log(
				ran.length ? `Migrated: ${ran.join(", ")}` : "Already up to date",
			);
			await maybeRegenSchema(options, this);
		}
	};
}

/**
 * `migration:rollback` — undo the latest batch, or with `--batch=N` roll back
 * everything applied after batch N (`--batch=0` rolls back all).
 */
export function migrationRollbackCommand(
	options: MigrationCommandOptions,
): AtlasCommandClass {
	return class MigrationRollback {
		static commandName = "migration:rollback";
		static description =
			"Roll back the latest batch (or --batch=N; --force in prod)";
		static options = { startApp: true };
		static flags = [
			flag("batch", "number", {
				description: "Roll back everything applied after batch N (0 = all)",
			}),
			forceFlag(),
			noSchemaGenerateFlag(),
		];

		declare batch?: number;
		declare force: boolean;
		declare noSchemaGenerate: boolean;

		async run(): Promise<void> {
			const runner = resolveRunner(options);
			if (!runner) return;
			const batch = parseBatchFlag(this.batch);
			if (batch === "invalid") {
				console.error("[atlas] --batch must be a non-negative integer");
				process.exitCode = 1;
				return;
			}
			const force = this.force === true;
			if (!(await consentToDestroy(this, runner, force, PRODUCTION_CONSENT))) {
				console.log("Rollback skipped: production consent not given");
				return;
			}
			const rolled = await runner.rollback(
				batch === undefined ? { force } : { batch, force },
			);
			console.log(
				rolled.length
					? `Rolled back: ${rolled.join(", ")}`
					: "Nothing to roll back",
			);
			await maybeRegenSchema(options, this);
		}
	};
}

/** `migration:status` — list every migration and whether it is applied. */
export function migrationStatusCommand(
	options: MigrationCommandOptions,
): AtlasCommandClass {
	return class MigrationStatus {
		static commandName = "migration:status";
		static description = "Show applied and pending migrations";
		static options = { startApp: true };

		async run(): Promise<void> {
			const runner = resolveRunner(options);
			if (!runner) return;
			const rows = await runner.status();
			if (rows.length === 0) {
				console.log("No migrations found");
				return;
			}
			for (const row of rows) {
				const batch = row.batch === undefined ? "" : ` (batch ${row.batch})`;
				console.log(`${row.status.padEnd(8)} ${row.name}${batch}`);
			}
		}
	};
}

/** `migration:reset` — roll back every applied migration. */
export function migrationResetCommand(
	options: MigrationCommandOptions,
): AtlasCommandClass {
	return class MigrationReset {
		static commandName = "migration:reset";
		static description =
			"Roll back all migrations (--force to override prod guard)";
		static options = { startApp: true };
		static flags = [forceFlag(), noSchemaGenerateFlag()];

		declare force: boolean;
		declare noSchemaGenerate: boolean;

		async run(): Promise<void> {
			const runner = resolveRunner(options);
			if (!runner) return;
			const force = this.force === true;
			if (!(await consentToDestroy(this, runner, force, PRODUCTION_CONSENT))) {
				console.log("Reset skipped: production consent not given");
				return;
			}
			const rolled = await runner.reset({ force });
			console.log(
				rolled.length
					? `Rolled back: ${rolled.join(", ")}`
					: "Nothing to reset",
			);
			await maybeRegenSchema(options, this);
		}
	};
}

/** `migration:unlock` — force-clear a stuck migration lock (Lucid `migration:unlock`). */
export function migrationUnlockCommand(
	options: MigrationCommandOptions,
): AtlasCommandClass {
	return class MigrationUnlock {
		static commandName = "migration:unlock";
		static description = "Force-clear a stuck migration lock";
		static options = { startApp: true };

		async run(): Promise<void> {
			const runner = resolveRunner(options);
			if (!runner) return;
			const cleared = await runner.forceUnlock();
			console.log(
				cleared ? "Migration lock cleared" : "No migration lock was held",
			);
		}
	};
}

/** `migration:fresh` — drop every table, then re-run all migrations (Lucid `migration:fresh`). */
export function migrationFreshCommand(
	options: MigrationCommandOptions,
): AtlasCommandClass {
	return class MigrationFresh {
		static commandName = "migration:fresh";
		static description =
			"Drop all tables, then re-run every migration (--force to override prod guard)";
		static options = { startApp: true };
		static flags = [forceFlag(), schemaPathOption(), noSchemaGenerateFlag()];

		declare force: boolean;
		declare schemaPath?: string;
		declare noSchemaGenerate: boolean;

		async run(): Promise<void> {
			const runner = resolveRunner(options);
			if (!runner) return;
			const force = this.force === true;
			// One question for the whole command: the wipe and the re-run.
			if (!(await consentToDestroy(this, runner, force, WIPE_CONSENT))) {
				console.log("Fresh skipped: production consent not given");
				return;
			}
			const { executed } = await runner.fresh({
				force,
				schemaPath: this.schemaPath ?? options.schemaPath,
			});
			console.log(
				executed.length
					? `Dropped all tables, re-ran: ${executed.join(", ")}`
					: "Dropped all tables (no migrations to run)",
			);
			await maybeRegenSchema(options, this);
		}
	};
}

/** `migration:refresh` — roll everything back, then re-run all migrations. */
export function migrationRefreshCommand(
	options: MigrationCommandOptions,
): AtlasCommandClass {
	return class MigrationRefresh {
		static commandName = "migration:refresh";
		static description =
			"Roll back all migrations, then re-run them (--force to override prod guard)";
		static options = { startApp: true };
		static flags = [forceFlag(), noSchemaGenerateFlag()];

		declare force: boolean;
		declare noSchemaGenerate: boolean;

		async run(): Promise<void> {
			const runner = resolveRunner(options);
			if (!runner) return;
			const force = this.force === true;
			// One question for the whole command: the reset and the re-run.
			if (!(await consentToDestroy(this, runner, force, PRODUCTION_CONSENT))) {
				console.log("Refresh skipped: production consent not given");
				return;
			}
			const { rolled, executed } = await runner.refresh({ force });
			console.log(`Rolled back: ${rolled.length}, re-ran: ${executed.length}`);
			await maybeRegenSchema(options, this);
		}
	};
}

/** `db:wipe` — drop every table, including the migrations bookkeeping table. */
export function dbWipeCommand(
	options: MigrationCommandOptions,
): AtlasCommandClass {
	return class DbWipe {
		static commandName = "db:wipe";
		static description =
			"Drop all tables including the migrations table (--force to override prod guard)";
		static options = { startApp: true };
		static flags = [forceFlag()];

		declare force: boolean;

		async run(): Promise<void> {
			const runner = resolveRunner(options);
			if (!runner) return;
			const force = this.force === true;
			if (!(await consentToDestroy(this, runner, force, WIPE_CONSENT))) {
				console.log("Wipe skipped: production consent not given");
				return;
			}
			await runner.wipe({ force });
			console.log("Dropped all tables");
		}
	};
}

/** Scaffold body for a fresh migration (`make:migration`). */
const MIGRATION_STUB = `import { Migration } from '@c9up/atlas'

export default class extends Migration {
  async up() {
    // this.schema.createTable('table_name', (table) => {
    //   table.increments('id')
    // })
  }

  async down() {
    // this.schema.dropTable('table_name')
  }
}
`;

/**
 * `make:migration <name>` — scaffold a timestamped migration file in
 * `migrationsDir`. The `Date.now()` prefix keeps files in creation order under
 * the runner's lexicographic sort (same convention as AdonisJS/Lucid). The name
 * is validated (no path separators / traversal) and the file is written with
 * `wx` so an existing migration is never clobbered.
 */
export function makeMigrationCommand(
	options: MigrationCommandOptions,
): AtlasCommandClass {
	return class MakeMigration {
		static commandName = "make:migration";
		static description = "Scaffold a new timestamped migration file";
		// Filesystem only — writing a migration must not need a reachable
		// database, which is the whole reason you are writing one.
		static options = { startApp: false };
		static args = [argument("name", { description: "Migration file name" })];
		static flags = [
			flag("connection", "string", {
				description:
					"Which connection's migrations directory to write into (config/database.ts)",
			}),
		];

		declare name: string;
		declare connection?: string;

		async run(): Promise<void> {
			// A missing name never reaches here: the kernel reports the required
			// argument by name before `run()`.
			try {
				assertSafeName(
					this.name,
					(message) => new E_ATLAS_MIGRATION_INVALID([message]),
					"migration",
				);
			} catch {
				console.error(`[atlas] invalid migration name: ${this.name}`);
				process.exitCode = 1;
				return;
			}

			// The application has not booted, so the configured path is read off
			// disk rather than out of memory. Without this the command wrote to
			// the default while the project's own directory sat in the config
			// file next door — silently, which is the part that costs.
			const resolved = await resolveDir(
				"migrations",
				options.migrationsDir,
				this.connection,
			);
			if (resolved.problem !== undefined) {
				console.error(`[atlas] ${resolved.problem}`);
				if (this.connection !== undefined) {
					process.exitCode = 1;
					return;
				}
			}

			const fileName = `${Date.now()}_${this.name}.ts`;
			const filePath = path.join(resolved.dir, fileName);
			await fsp.mkdir(resolved.dir, { recursive: true });
			await fsp.writeFile(filePath, MIGRATION_STUB, { flag: "wx" });
			console.log(`Created ${filePath}`);
		}
	};
}

/**
 * `make:outbox-migration` — write the migration that creates the outbox
 * tables of ream's durable events (`outbox`, `event_deliveries`), the way
 * `@adonisjs/limiter` writes `create_rate_limits_table`. `--tenant` adds the
 * nullable `tenant_id` column.
 */
export function makeOutboxMigrationCommand(
	options: MigrationCommandOptions,
): AtlasCommandClass {
	return class MakeOutboxMigration {
		static commandName = "make:outbox-migration";
		static description =
			"Write the migration creating the durable-event outbox tables (PostgreSQL)";
		static options = { startApp: false };
		static flags = [
			flag("tenant", "boolean", {
				description: "Add a nullable tenant_id column to the outbox table",
			}),
			flag("connection", "string", {
				description:
					"Which connection's migrations directory to write into (config/database.ts)",
			}),
		];

		declare tenant: boolean;
		declare connection?: string;

		async run(): Promise<void> {
			const resolved = await resolveDir(
				"migrations",
				options.migrationsDir,
				this.connection,
			);
			if (resolved.problem !== undefined) {
				console.error(`[atlas] ${resolved.problem}`);
				if (this.connection !== undefined) {
					process.exitCode = 1;
					return;
				}
			}
			const filePath = path.join(
				resolved.dir,
				`${Date.now()}_create_outbox_tables.ts`,
			);
			await fsp.mkdir(resolved.dir, { recursive: true });
			await fsp.writeFile(
				filePath,
				outboxMigrationSource({ tenant: this.tenant === true }),
				{ flag: "wx" },
			);
			console.log(`Created ${filePath}`);
		}
	};
}

/**
 * Flags shared by several migration commands.
 *
 * Declared per command rather than inherited: `migration:status` takes neither
 * `--force` nor `--schema-path`, and listing them anyway would put flags in its
 * help that it ignores.
 */
const PRODUCTION_CONSENT =
	"You are in production environment. Want to continue running migrations?";
const WIPE_CONSENT =
	"You are in production environment. Want to continue wiping the database?";

/**
 * Whether the command runs in production: the application's `inProduction`
 * when the kernel handed one over, else `REAM_ENV`/`NODE_ENV`, as the runner's rollback
 * guard reads it.
 */
export function inProduction(command: object): boolean {
	let app: unknown;
	try {
		app = Reflect.get(command, "app");
	} catch {
		// The kernel's `app` getter throws for a command that did not ask for it.
		app = undefined;
	}
	if (
		typeof app === "object" &&
		app !== null &&
		"inProduction" in app &&
		typeof app.inProduction === "boolean"
	) {
		return app.inProduction;
	}
	return isProductionEnvironment();
}

/**
 * Ask the operator through the console prompt the kernel hands every command
 * (Lucid `takeProductionConsent`). No prompt, or one that is cancelled or
 * fails (a non-interactive run), counts as "no".
 */
export async function takeProductionConsent(
	command: object,
	question = PRODUCTION_CONSENT,
): Promise<boolean> {
	const prompt: unknown = Reflect.get(command, "prompt");
	if (
		typeof prompt !== "object" ||
		prompt === null ||
		!("confirm" in prompt) ||
		typeof prompt.confirm !== "function"
	) {
		return false;
	}
	try {
		return (await Reflect.apply(prompt.confirm, prompt, [question])) === true;
	} catch {
		return false;
	}
}

/**
 * The consent of a command that destroys data (Lucid: `db:wipe`,
 * `migration:rollback` and the commands built on them each ask). In
 * production without `--force`, the runner's hard refusal
 * (`disableRollbacksInProduction`, on by default) answers first — it throws
 * without a question; with the option off, the operator is asked, and a
 * missing, cancelled or failed prompt is a "no".
 */
async function consentToDestroy(
	command: object,
	runner: MigrationRunner,
	force: boolean,
	question: string,
): Promise<boolean> {
	if (force || !inProduction(command)) return true;
	if (runner.refusesDestructiveRunsInProduction) return true;
	return takeProductionConsent(command, question);
}

export const forceFlag = () =>
	flag("force", "boolean", {
		description: "Override the production guard",
	});

const schemaPathOption = () =>
	flag("schemaPath", "string", {
		description: "Bootstrap from a schema dump before migrating",
	});

const noSchemaGenerateFlag = () =>
	flag("noSchemaGenerate", "boolean", {
		description: "Skip regenerating the schema file afterwards",
	});

/**
 * Regenerate the schema file after a mutating migration command (Adonis Lucid's
 * post-migration `schema:generate`) — unless it's disabled, has no `outputPath`,
 * or the run passed `--no-schema-generate`.
 */
async function maybeRegenSchema(
	options: MigrationCommandOptions,
	command: { noSchemaGenerate?: boolean },
): Promise<void> {
	const cfg = options.schemaGeneration;
	// Opt-in by configuring an outputPath; then ON unless explicitly disabled —
	// Adonis Lucid presents `enabled: false` as the OFF switch (default on).
	if (!cfg?.outputPath || cfg.enabled === false) return;
	if (command.noSchemaGenerate === true) return;
	const db = getDb();
	if (!db) return;
	const n = await generateSchemaFile(db, cfg);
	console.log(
		`Regenerated ${cfg.outputPath} (${n} table${n === 1 ? "" : "s"})`,
	);
}

/**
 * Parse the `--batch` flag: absent → undefined (default rollback), a
 * non-negative integer string → that number, anything else → `"invalid"`.
 */
function parseBatchFlag(
	value: number | undefined,
): number | undefined | "invalid" {
	// The kernel already rejected a non-numeric `--batch`; what is left to check
	// is that the number is a non-negative integer.
	if (value === undefined) return undefined;
	return Number.isInteger(value) && value >= 0 ? value : "invalid";
}
