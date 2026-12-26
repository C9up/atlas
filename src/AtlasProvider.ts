/**
 * AtlasProvider — Ream provider for the Atlas ORM.
 *
 * Connects to one or more databases via the Rust ream-db driver
 * (SQLite/PostgreSQL/MySQL). Runs migrations on boot for the default
 * connection.
 *
 * Multi-connection support (story 32.9):
 *
 *     // config/database.ts
 *     export default {
 *       default: 'primary',
 *       connections: {
 *         primary: { url: 'postgres://.../primary' },
 *         tenant1: { url: 'postgres://.../tenant1' },
 *       },
 *     }
 *
 *     // Code
 *     const primary = await app.container.resolve('db')          // default
 *     const tenant1 = await app.container.resolve('db:tenant1') // named
 */

import "./augmentations.js";
import {
	type AsyncDatabaseConnection,
	createNapiConnection,
} from "./adapters/NapiDbAdapter.js";
import type { SchemaGenerateOptions } from "./console/schemaGenerateCommand.js";
import {
	E_ATLAS_BOOT_FAILED,
	E_ATLAS_CONNECTION_UNAVAILABLE,
	E_ATLAS_MISSING_CONNECTION,
	E_ATLAS_NO_URL,
} from "./errors.js";
import {
	clearCastRegistry,
	setAtlasConnectionName,
	setAtlasDialect,
} from "./query/native.js";
import {
	type DatabaseAdapter,
	MigrationRunner,
} from "./schema/MigrationRunner.js";
import { dialectFromUrl } from "./utils/dialectFromUrl.js";
import { isDevelopmentEnvironment } from "./utils/environment.js";

/**
 * Structural slice of the host framework's app context — only the surface
 * AtlasProvider actually uses. Declared locally so atlas does NOT import
 * `@c9up/ream`; any framework whose context exposes a `config.get(key)`
 * reader and a `container.singleton(token, factory)` binder satisfies this
 * contract via TypeScript structural compatibility.
 *
 * The `token` type mirrors ream's `ServiceToken` union (`string | symbol |
 * ctor`) so AtlasProvider can grow into class-as-token / Symbol-keyed
 * bindings without re-coupling to `@c9up/ream`. AtlasProvider itself only
 * uses `string` tokens today.
 */
export interface AtlasAppContext {
	container: {
		singleton(
			token: string | symbol | (new (...args: never[]) => unknown),
			factory: () => unknown,
		): void;
		/**
		 * Optional reader — present on ream's real container. Used to look up the
		 * app emitter (`events`) so query events are bridged onto it as `db:query`
		 * (AdonisJS parity: `emitter.on('db:query', …)`). Structural, async-capable.
		 */
		resolve?(
			token: string | symbol | (new (...args: never[]) => unknown),
		): unknown | Promise<unknown>;
	};
	config: { get<T = unknown>(key: string): T | undefined };
	/**
	 * Optional reader — present on ream's real application.
	 *
	 * `'warmup'` means the application was assembled to be INSPECTED: a route
	 * listing, a codegen pass, a config dump. Providers still register, boot and
	 * start there, so anything that reaches outside the process has to ask. A
	 * host that does not implement it is treated as running, which is the safe
	 * reading for an embedding host that only ever runs.
	 */
	getMode?(): string;
}

/**
 * Forward one event to the application's emitter without letting it come back.
 *
 * `@adonisjs/events` declares `emit(): Promise<void>` and rethrows when a
 * listener fails and the application registered no error handler. These bridges
 * are driven by driver callbacks that nobody awaits, so that rejection had
 * nowhere to go and ended the process — a query-log listener taking down the
 * request it was observing.
 *
 * Called INSIDE the async function: `Promise.resolve(emit(...))` runs `emit`
 * first, so a synchronous throw would still escape.
 */
function forward(
	emitter: { emit: (event: string, data: unknown) => unknown },
	event: string,
	data: unknown,
): void {
	void (async () => emitter.emit(event, data))().catch((error: unknown) => {
		process.stderr.write(
			`[atlas] '${event}' listener failed: ${
				error instanceof Error ? error.message : String(error)
			}\n`,
		);
	});
}

/**
 * True when `x` looks like an event emitter with `emit(event, data)`.
 *
 * The return is `unknown`, not `void`: `void` ACCEPTS a promise-returning
 * function and then reads as if there were nothing to handle, which is exactly
 * how an Adonis emitter's rejection went unnoticed here.
 */
function hasEmit(
	x: unknown,
): x is { emit: (event: string, data: unknown) => unknown } {
	return (
		typeof x === "object" &&
		x !== null &&
		"emit" in x &&
		typeof x.emit === "function"
	);
}

/**
 * Canonical sqlite production pragma recipe.
 *
 *   journal_mode = WAL        // writes go to a side-log, readers don't block
 *   synchronous  = NORMAL     // one fsync per commit (on the WAL); recovery
 *                             // still rebuilds a consistent DB after crash
 *
 * Drops INSERT latency by ~5–10x vs sqlite's default
 * (`journal_mode=delete` + `synchronous=FULL`) without sacrificing
 * durability. Spread the constant into `pragmas` so app-specific overrides
 * stay literal:
 *
 *   pragmas: { ...SQLITE_PROD_PRAGMAS, foreign_keys: "ON" }
 */
export const SQLITE_PROD_PRAGMAS = Object.freeze({
	journal_mode: "WAL",
	synchronous: "NORMAL",
} as const);

/** One connection's settings. */
export interface ConnectionConfig {
	/**
	 * Connection URL: "sqlite:data/app.db", "postgres://...", "mysql://...".
	 * Lucid names this per-connection key `connection` — {@link connection} is
	 * accepted as an alias, so at least one of the two must be set.
	 */
	url?: string;
	/**
	 * Lucid's per-connection URL key (`connections: { primary: { connection: '…' } }`).
	 * Alias of {@link url}; `url` wins when both are present.
	 */
	connection?: string;
	/** Minimum pool connections (default: 1). Prefer the Lucid-shaped {@link pool}. */
	poolMin?: number;
	/** Maximum pool connections (default: 10). Prefer the Lucid-shaped {@link pool}. */
	poolMax?: number;
	/**
	 * Connection-pool sizing, Lucid-shaped — `pool: { min: 2, max: 10 }`. Takes
	 * precedence over the flat `poolMin`/`poolMax` when both are set.
	 *
	 * An open transaction holds one connection until it ends. A query sent to
	 * the database inside it, rather than to the transaction, takes another:
	 * with `max: 1` there is none, and it fails once the wait is over.
	 */
	pool?: { min?: number; max?: number };
	/**
	 * Emit a `db:query` event for every statement on this connection (Lucid's
	 * `debug` connection option). Off by default — subscribe with `onDbQuery`
	 * to receive them; with no subscriber nothing is emitted either way.
	 *
	 * In development every statement is reported regardless, so the profiler
	 * can count them; such an event carries `debug: false` and is not printed.
	 */
	debug?: boolean;
	/**
	 * Connection-level pragmas (sqlite only). Each entry becomes a
	 * `PRAGMA <key> = <value>;` issued before the first query.
	 *
	 * Most apps want `{ journal_mode: "WAL", synchronous: "NORMAL" }` —
	 * disk-backed, durable, and ~5–10x faster than the default
	 * `journal_mode=delete` + `synchronous=FULL` (two fsyncs per
	 * commit). Ignored for postgres / mysql URLs.
	 */
	pragmas?: Record<string, string | number>;
	/**
	 * Retry the INITIAL connection if it fails — useful when the DB starts a
	 * moment after the app (docker-compose / k8s) or for a transient boot blip.
	 * Extra attempts beyond the first (default 0 — single attempt).
	 */
	connectRetries?: number;
	/** Base backoff in ms between connect attempts (exponential, capped 30s; default 200). */
	connectBackoffMs?: number;
	/**
	 * Per-attempt acquire timeout in ms. sqlx already retries connection
	 * establishment internally up to this window (~30s default), so lower it to
	 * make each `connectRetries` attempt give up faster (e.g. 5 × 2s).
	 */
	connectTimeoutMs?: number;

	migrations?: {
		/** @deprecated Use the Lucid-shaped {@link paths}. */
		path?: string;
		/** Migration directories, Lucid-shaped — `paths: ['database/migrations']`. */
		paths?: string[];
		/**
		 * Custom name for the migrations tracking table — Adonis Lucid
		 * `migrations.tableName`. Defaults to `"ream_migrations"`. Must match
		 * `/^[A-Za-z_][A-Za-z0-9_]*$/` — the `MigrationRunner` constructor throws
		 * `E_ATLAS_MIGRATION_INVALID_TABLE_NAME` otherwise.
		 */
		tableName?: string;
		/** @deprecated Use the Lucid-shaped {@link tableName}, which wins when both are set. */
		table?: string;
		/**
		 * Refuse rollback / reset / refresh / fresh / wipe when `REAM_ENV` or
		 * `NODE_ENV` is `production` (or `prod`), unless the command is given `--force` (Adonis Lucid
		 * `migrations.disableRollbacksInProduction`). On by default.
		 */
		disableRollbacksInProduction?: boolean;
		/**
		 * Run pending migrations while the application boots. OFF, and off in
		 * every environment — upstream migrates from the explicit
		 * `migration:run` command and nowhere else.
		 *
		 * Booting is the wrong moment for two reasons that are not about taste:
		 * `warmUp()` boots too, so a route listing or a codegen pass mutated the
		 * schema; and every replica of a rolling deploy boots at once, so they
		 * raced each other to migrate the same database.
		 *
		 * Turn it on for a host that genuinely owns its database alone — a
		 * container that starts once, an embedded app on a file database. The
		 * CLI's `REAM_SKIP_BOOT_MIGRATE=1` still wins, so a migration command
		 * never migrates twice.
		 *
		 * IGNORED WHEN `NODE_ENV === 'development'`. The reason boot-time
		 * migration is wanted at all is that a container has no terminal to run
		 * a command in; a development machine has one. And development is the
		 * one environment where the process restarts constantly, so every save
		 * replayed the migrations while the previous instance still held the
		 * lock — two failures per saved file. Skipping it there is not a
		 * safety rail, it is the option doing what it was asked for in the
		 * setting it was asked for.
		 */
		autoRun?: boolean;
		/**
		 * Sort migration files with a numeric-aware comparator (`2_x` before
		 * `10_x`). Adonis Lucid `migrations.naturalSort`. Defaults to `false`
		 * (plain lexicographic, correct for `make:migration`'s fixed-width prefix).
		 */
		naturalSort?: boolean;
		/**
		 * Run every migration OUTSIDE a transaction. Adonis Lucid
		 * `migrations.disableTransactions`. A single migration can also opt out with
		 * `static disableTransactions = true`; the effective value is their OR.
		 * Defaults to `false`.
		 */
		disableTransactions?: boolean;
	};
	/**
	 * Where the seeder files live, and how they are ordered. Lucid keeps this on
	 * the connection too (`seeders: { paths: ['database/seeders'] }`); the
	 * commands default to `database/seeders` when it is absent.
	 */
	seeders?: {
		/** Seeder directories. Only the first is used — one connection, one source. */
		paths?: string[];
		/** Sort files numerically (`2_x` before `10_x`) — Lucid `naturalSort`. */
		naturalSort?: boolean;
	};
	/**
	 * Where `make:factory` scaffolds. Not a Lucid key — Lucid resolves it from
	 * the application's `database/factories` directory, which atlas cannot read
	 * without depending on the framework, so it is configured here and defaults
	 * to the same path.
	 */
	factories?: {
		/** Directory the factory files are scaffolded into. */
		path?: string;
	};
	/**
	 * Schema-file generation — Lucid `schemaGeneration`, on the connection.
	 * `schema:generate` needs `outputPath`; without it the command says so
	 * rather than guessing a path to write into.
	 */
	schemaGeneration?: SchemaGenerateOptions;
}

/** Full database config — single-connection (legacy) OR multi-connection. */
export interface AtlasDatabaseConfig extends ConnectionConfig {
	/**
	 * Name of the default connection when `connections` is set (Lucid's top-level
	 * `connection`). `default` is a deprecated alias — `connection` wins when both
	 * are set. Defaults to `"primary"`.
	 */
	connection?: string;
	/** @deprecated Use {@link connection} (the Lucid key). */
	default?: string;
	/** Named connections. When present, top-level `url` is treated as `connections[default].url`. */
	connections?: Record<string, ConnectionConfig>;
	/**
	 * Boot-time schema verification. When set, atlas reconciles each listed
	 * model's `@Column` metadata against the LIVE database schema after boot and
	 * reports drift (typo'd / missing columns, type mismatches, unmapped NOT NULL
	 * columns). `mode: "throw"` (default) fails the boot on drift; `"warn"` logs
	 * and continues. Atlas has no global entity registry by design — list your
	 * models here (mirrors Lucid, where `ace` is pointed at your models dir).
	 */
	verifySchema?: {
		entities: ReadonlyArray<new (...args: unknown[]) => unknown>;
		mode?: "throw" | "warn";
	};
	/**
	 * Print every executed statement to the console (Lucid's
	 * `prettyPrintDebugQueries`).
	 *
	 * Needs `debug: true` on the connection as well — that flag is what makes a
	 * statement emit at all, and this one installs the listener that shows it.
	 * Two flags rather than one, exactly as upstream: a host that ships its own
	 * `db:query` listener wants the events without a second printer writing over
	 * its output.
	 *
	 * Development only. It writes one line per query, bindings included, and a
	 * request that runs forty statements prints forty lines.
	 */
	prettyPrintDebugQueries?: boolean;
}

/**
 * Every key `migrations` understands. An unrecognised one is reported.
 *
 * A config object is only type-checked when it goes through `defineConfig`, and
 * a plain `export default { ... }` is not. So when `autoRunInProduction` became
 * `autoRun`, the old key was accepted, ignored, and migrations quietly stopped
 * running: a deployment came up on an empty schema and answered every request
 * with `relation "x" does not exist`, and a CI run went red weeks later for the
 * same reason. Nothing said anything, because nothing was looking.
 *
 * A warning rather than a throw: a key that does nothing has never broken a
 * running application, and refusing to boot over one would turn a typo into an
 * outage of its own.
 */
const KNOWN_MIGRATION_KEYS = new Set([
	"path",
	"paths",
	"tableName",
	"table",
	"disableRollbacksInProduction",
	"autoRun",
	"naturalSort",
	"disableTransactions",
]);

function warnUnknownMigrationKeys(migrations: unknown, where: string): void {
	if (typeof migrations !== "object" || migrations === null) return;
	const unknown = Object.keys(migrations).filter(
		(key) => !KNOWN_MIGRATION_KEYS.has(key),
	);
	if (unknown.length === 0) return;
	console.warn(
		`[atlas] ${where}: ${unknown.map((k) => `"${k}"`).join(", ")} ` +
			`${unknown.length === 1 ? "is not a known option and is" : "are not known options and are"} ignored. ` +
			`Known: ${[...KNOWN_MIGRATION_KEYS].join(", ")}. ` +
			"Wrap the config in `defineConfig()` from @c9up/atlas to catch this at compile time.",
	);
}

export default class AtlasProvider {
	/** Map of connection name → open connection. Populated at boot. */
	#connections = new Map<string, AsyncDatabaseConnection>();
	#defaultName = "primary";
	/** Unsubscribe for the `db:query` → app-emitter bridge, torn down on shutdown. */
	#dbQueryBridge?: () => void;
	/** Unsubscribe for the `prettyPrintDebugQueries` printer. */
	#queryPrinter?: () => void;

	constructor(protected app: AtlasAppContext) {}

	/** Resolve a live connection by name, or throw — never hand out a closed one
	 * (used by the `db`/`db:<name>` container factories so a failed-boot or
	 * post-shutdown lookup fails loudly instead of returning a dead handle). */
	#requireConnection(name: string): AsyncDatabaseConnection {
		const conn = this.#connections.get(name);
		if (!conn) {
			throw new E_ATLAS_CONNECTION_UNAVAILABLE([name]);
		}
		return conn;
	}

	/**
	 * Bind every connection token, lazily — nothing is opened here.
	 *
	 * The bindings used to be registered inside `boot()`, AFTER the pools
	 * opened, so whether `container.make('db')` resolved depended on which
	 * provider booted first: one that reached for the database in its own
	 * `boot()` found the token unbound, and read that as "atlas is not
	 * installed" rather than "not open yet".
	 *
	 * Upstream binds in `register()` for the same reason — its provider
	 * registers `Database` and `QueryClient` as lazy singletons and opens
	 * nothing. Config is loaded before providers register, so the connection
	 * NAMES are known here; the factories resolve through `#connections`, which
	 * `boot()` fills. Resolving before then fails by name.
	 */
	register() {
		const config = this.app.config.get<AtlasDatabaseConfig>("database");
		if (!config) return;
		const { connections, defaultName } = this.#resolveConnections(config);
		this.#defaultName = defaultName;

		for (const name of Object.keys(connections)) {
			const named = (): AsyncDatabaseConnection =>
				this.#requireConnection(name);
			this.app.container.singleton(`atlas.db:${name}`, named);
			this.app.container.singleton(`db:${name}`, named);
		}

		// The default under the short aliases. Namespaced by the package that
		// owns it, the way upstream namespaces `lucid.db`, `auth.manager` and
		// `drive.manager` by theirs. The bare token stays bound beside it: it is
		// what every existing `container.make(...)` asks for, and a token is not
		// worth breaking an application over.
		const defaultConnection = (): AsyncDatabaseConnection =>
			this.#requireConnection(this.#defaultName);
		this.app.container.singleton("atlas.db", defaultConnection);
		this.app.container.singleton("db", defaultConnection);
		this.app.container.singleton("atlas.db.connection", defaultConnection);
		this.app.container.singleton("db.connection", defaultConnection);
	}

	/**
	 * Bridge atlas's `db:query` observability onto the app emitter so consumers
	 * use the AdonisJS API — `emitter.on('db:query', (query) => …)`. The agnostic
	 * `onDbQuery(listener)` primitive stays available for hosts without an emitter.
	 * No-op when the container exposes no `events` emitter.
	 */
	async #bridgeDbQueryEvents(): Promise<void> {
		const resolve = this.app.container.resolve;
		if (typeof resolve !== "function") return;
		let emitter: unknown;
		try {
			emitter = await resolve.call(this.app.container, "events");
		} catch {
			return; // no emitter bound — `onDbQuery` remains the way to observe
		}
		if (!hasEmit(emitter)) return;
		const { onDbQuery } = await import("./events.js");
		this.#dbQueryBridge?.();
		this.#dbQueryBridge = onDbQuery((event) => {
			forward(emitter, "db:query", event);
		});
	}

	/**
	 * Install the default `db:query` printer, Lucid's `prettyPrintDebugQueries`.
	 *
	 * Without it atlas has every piece — the `debug` connection flag, the
	 * listener registry, `prettyPrintQuery` — and prints nothing, so an app has
	 * to write the listener itself to see its own SQL. Upstream ships the
	 * listener; so do we.
	 */
	async #installQueryPrinter(config: AtlasDatabaseConfig): Promise<void> {
		if (config.prettyPrintDebugQueries !== true) return;
		const { onDbQuery, prettyPrintQuery } = await import("./events.js");
		// Idempotent for the same reason the bridges are: a boot that failed
		// after this point and retried used to install a second printer, and
		// every query printed twice.
		this.#queryPrinter?.();
		this.#queryPrinter = onDbQuery((event) => {
			// A statement reported only because this is development is for the
			// profiler: the printer shows what `debug` asked for, as upstream.
			if (event.debug === false) return;
			console.log(prettyPrintQuery(event));
		});
	}

	/** Teardown for the refused-statement → app-emitter bridge. */
	#unsafeBridge?: () => void;

	/**
	 * Bridge a refused statement onto the app emitter as `db:unsafe`.
	 *
	 * The query builder binds every value, so an injection payload arriving as a
	 * value is compared, never parsed. What reaches this bridge is the other
	 * vector: user input that landed where a value cannot go — a column name, a
	 * sort direction, a SELECT expression — and was refused.
	 *
	 * atlas reports; the application decides. It does not know who made the
	 * request, and the right response is not the same everywhere: while
	 * developing, a refusal is usually a fault in the code being written and
	 * deserves a notification; in production, on code a test suite has already
	 * run, the string must have CHANGED to fail now — and what changes between
	 * two runs of the same code came in with the request. That is a decision
	 * about a person, so it belongs to the host, which is the only side that
	 * knows who they are.
	 *
	 * No-op when the container exposes no `events` emitter; the agnostic
	 * `onUnsafeStatement(listener)` primitive stays available either way.
	 */
	async #bridgeUnsafeStatements(): Promise<void> {
		const resolve = this.app.container.resolve;
		if (typeof resolve !== "function") return;
		let emitter: unknown;
		try {
			emitter = await resolve.call(this.app.container, "events");
		} catch {
			return; // no emitter bound — `onUnsafeStatement` remains the way
		}
		if (!hasEmit(emitter)) return;
		const { onUnsafeStatement } = await import("./events.js");
		this.#unsafeBridge?.();
		this.#unsafeBridge = onUnsafeStatement((event) => {
			forward(emitter, "db:unsafe", event);
		});
	}

	/** Teardown for the connection-lifecycle → app-emitter bridge. */
	#connectionBridge?: () => void;

	/**
	 * Bridge the connection manager's lifecycle events onto the app emitter as
	 * AdonisJS's `db:connection:connect` / `db:connection:disconnect` /
	 * `db:connection:error` (`[error, node]`). No-op without an `events` emitter.
	 */
	async #bridgeConnectionEvents(): Promise<void> {
		const resolve = this.app.container.resolve;
		if (typeof resolve !== "function") return;
		let emitter: unknown;
		try {
			emitter = await resolve.call(this.app.container, "events");
		} catch {
			return;
		}
		if (!hasEmit(emitter)) return;
		const { connectionManager } = await import("./services/db.js");
		const mgr = connectionManager();
		this.#connectionBridge?.();
		const onConnect = (node: unknown) =>
			forward(emitter, "db:connection:connect", node);
		const onDisconnect = (node: unknown) =>
			forward(emitter, "db:connection:disconnect", node);
		const onError = (node: unknown, err?: unknown) =>
			forward(emitter, "db:connection:error", [err, node]);
		mgr.on("connect", onConnect);
		mgr.on("disconnect", onDisconnect);
		mgr.on("error", onError);
		this.#connectionBridge = () => {
			mgr.off("connect", onConnect);
			mgr.off("disconnect", onDisconnect);
			mgr.off("error", onError);
		};
	}

	/**
	 * True when the application was assembled to be inspected rather than run.
	 *
	 * `ream inspect`, a route listing or a codegen pass go through `warmUp()`,
	 * which runs register, boot and start — so a provider that opens a pool in
	 * boot made every one of those commands require a reachable database, and
	 * `shutdown()` never fires on that path, so the pools stayed open.
	 */
	#isInspecting(): boolean {
		return this.app.getMode?.() === "warmup";
	}

	async boot() {
		const config = this.app.config.get<AtlasDatabaseConfig>("database");
		if (!config) return;

		// Nothing here reaches the database during an inspection. A route listing
		// does not need a connection, and it must not need a server to be up.
		// Resolving `db` in this mode fails by name rather than answering a
		// handle to a pool that was never opened.
		if (this.#isInspecting()) return;

		// Normalize: if `connections` is not set, build a single-entry map from top-level config.
		const { connections, defaultName } = this.#resolveConnections(config);
		this.#defaultName = defaultName;

		// Bridge query observability onto the app emitter — AdonisJS parity, so
		// consumers write `emitter.on('db:query', …)` (see #bridgeDbQueryEvents).
		await this.#bridgeDbQueryEvents();
		// And the printer that shows them, when the app asked for it.
		await this.#installQueryPrinter(config);
		// And a statement the compiler REFUSED — the one signal the query builder
		// produces that is about a request rather than about the database.
		await this.#bridgeUnsafeStatements();
		// Bridge connection lifecycle events too, BEFORE opening pools so the boot
		// `connect` events reach the app emitter (`db:connection:connect`).
		await this.#bridgeConnectionEvents();

		// Import the services/db proxy BEFORE opening any pool: if this import ever
		// failed (packaging/bundle issue), we must not have leaked open connections,
		// and the cleanup catch below needs it available.
		const dbServices = await import("./services/db.js");

		// Open every connection in parallel — multi-database apps with slow-to-
		// handshake drivers (Postgres over TLS, RDS proxies) previously paid the
		// sum of the round-trip times on boot; now it's the max.
		//
		// `Promise.allSettled` lets us distinguish successes from failures without
		// losing the already-opened connections. If any connection rejected, we
		// close every successful one before rethrowing so a partial boot never
		// leaks pools/sockets.
		const entries = Object.entries(connections);
		// Register every connection's config up front (Lucid `manager.add`), so the
		// manager knows all connections — including any that fail to open below.
		for (const [name, settings] of entries) {
			dbServices.connectionManager().add(name, settings);
		}
		const results = await Promise.allSettled(
			entries.map(([name, settings]) =>
				createNapiConnection(
					settings.url,
					settings.pool?.min ?? settings.poolMin ?? 1,
					settings.pool?.max ?? settings.poolMax ?? 10,
					settings.pragmas,
					{
						retries: settings.connectRetries,
						backoffMs: settings.connectBackoffMs,
						timeoutMs: settings.connectTimeoutMs,
					},
					{ debug: settings.debug ?? false, connectionName: name },
				),
			),
		);
		const failures: Array<{ name: string; error: unknown }> = [];
		const successes: Array<{ name: string; conn: AsyncDatabaseConnection }> =
			[];
		results.forEach((r, i) => {
			// `results` came from `entries`, one for one, so the pair is there.
			const entry = entries[i];
			if (entry === undefined) return;
			const [name] = entry;
			if (r.status === "fulfilled") successes.push({ name, conn: r.value });
			else failures.push({ name, error: r.reason });
		});
		if (failures.length > 0) {
			// Surface each failure through the manager → app emitter as
			// `db:connection:error` ([error, node]) before rolling back.
			for (const f of failures) {
				dbServices.connectionManager().reportConnectError(f.name, f.error);
			}
			// The SAME rollback the late-failure path runs. Two teardowns written
			// separately is how one of them ends up missing a step — this one
			// was, for the event bridges.
			await this.#rollbackBoot(successes, config, entries);
			const [first = { name: "(unknown)", error: new Error("unknown") }] =
				failures;
			const others = failures
				.slice(1)
				.map((f) => `${f.name}: ${String(f.error)}`)
				.join("; ");
			throw new E_ATLAS_BOOT_FAILED(
				[
					`AtlasProvider: failed to open ${failures.length} connection(s) — ` +
						`'${first.name}' failed: ${String(first.error)}` +
						(others ? ` (also: ${others})` : ""),
				],
				{ cause: first.error },
			);
		}
		// Everything past this point runs AFTER the pools are open — an invalid
		// default connection, a boot-time migration crash, etc. must not leak the
		// sockets/pools we just opened. On any failure, tear them all down and
		// undo the registry/service bindings before rethrowing.
		try {
			// Validate the default connection opened BEFORE binding anything: a bad
			// default must fail while the container/registry are still untouched, so
			// we never leave handles pointing at connections we're about to close.
			const defaultEntry = successes.find((s) => s.name === defaultName);
			if (!defaultEntry) {
				throw new E_ATLAS_MISSING_CONNECTION(
					`AtlasProvider: default connection '${defaultName}' is not defined in config.database.connections`,
				);
			}
			const defaultConn = defaultEntry.conn;

			// The container tokens were bound in `register()`; what happens here
			// is filling the map their factories read, plus the named-connection
			// registry that `BaseModel.connection` / `Factory.connection()` /
			// `getConnection(name)` use.
			for (const { name, conn } of successes) {
				this.#connections.set(name, conn);
				dbServices.registerConnection(name, conn, connections[name]);
			}

			// Populate the `@c9up/atlas/services/db` proxy so apps can
			// `import db from '@c9up/atlas/services/db'` from anywhere.
			dbServices.setDb(defaultConn);

			// Record the config too: the commands atlas ships read their paths from
			// it, the way Lucid's read `connection.config.migrations.paths`.
			dbServices.setDatabaseConfig(config, defaultName);

			// The dialect set module-wide is the DEFAULT connection's dialect.
			// Per-connection dialect (when a user hits a non-default) is read from
			// the connection URL at query time by each call site that cares.
			setAtlasDialect(dialectFromUrl(connections[defaultName]?.url ?? ""));
			// Named alongside the dialect, and for the same reason: the compiler
			// is a pure function with no connection, so a refusal it reports has
			// to be told which one it was building for.
			setAtlasConnectionName(defaultName);

			// Booting does not migrate. Upstream runs migrations from one place
			// only — the explicit `migration:run` command — and the reason is not
			// ceremony: boot also runs under `warmUp()`, so a route listing or a
			// codegen pass silently mutated the schema, and every replica of a
			// rolling deploy raced to migrate the same database.
			//
			// `migrations.autoRun` brings the old behaviour back for a host that
			// wants it (a single-process dev box, an embedded app that owns its
			// file database). It is off unless asked for.
			warnUnknownMigrationKeys(config.migrations, "config.migrations");
			for (const [name, block] of Object.entries(config.connections ?? {})) {
				warnUnknownMigrationKeys(
					block.migrations,
					`config.connections.${name}.migrations`,
				);
			}
			// The default connection's block — where `configure` writes it and
			// where upstream's migrator reads it (the connection's own config).
			// Reading the top level alone ignored a generated project's table
			// name, paths and autoRun, so boot and `migration:run` tracked runs
			// in two different tables. NAMED DEVIATION: a top-level block is
			// still read as the fallback, key by key, because the flat
			// single-connection form IS a connection config and existing apps
			// keep `migrations` there. Same resolution as the commands.
			const migrations = dbServices.connectionConfigFor(defaultName).migrations;
			const migrationsPath = migrations?.paths?.[0] ?? migrations?.path;
			// The CLI sets this when a migration command booted us: that run drives
			// migrations itself, and must not have boot do it first.
			const cliDrivesMigrations = process.env.REAM_SKIP_BOOT_MIGRATE === "1";
			// Not in development — see `autoRun`'s note. A dev server restarts on
			// every change, and each restart raced the previous instance for the
			// migration lock; the option exists so a CONTAINER need not run a
			// command, and a development machine has a terminal.
			const isDevelopment = isDevelopmentEnvironment();
			const autoMigrate =
				migrations?.autoRun === true && !cliDrivesMigrations && !isDevelopment;
			// Register with the framework's migration registry, so `ream migrate`
			// can drive atlas without naming it. Independent of auto-migrate: the
			// CLI sets REAM_SKIP_BOOT_MIGRATE precisely so boot does NOT migrate,
			// and that is exactly the run that needs the registration.
			if (migrationsPath) {
				await this.#registerMigrationSource(
					migrationsPath,
					connections[defaultName]?.url ?? "",
					defaultConn,
					migrations?.tableName ?? migrations?.table,
					{
						naturalSort: migrations?.naturalSort,
						disableTransactions: migrations?.disableTransactions,
					},
				);
			}
			if (migrationsPath && autoMigrate) {
				await this.#runMigrations(
					migrationsPath,
					connections[defaultName]?.url ?? "",
					defaultConn,
					migrations?.tableName ?? migrations?.table,
					{
						naturalSort: migrations?.naturalSort,
						disableTransactions: migrations?.disableTransactions,
					},
				);
			}
		} catch (err) {
			await this.#rollbackBoot(successes, config, entries);
			throw err;
		}
	}

	/**
	 * Undo a boot, whatever stage it failed at.
	 *
	 * The late-failure path used to close the connections and stop there, so a
	 * boot that got as far as registering the migration source — or that failed
	 * inside `autoRun` — left three things behind: the source, so the NEXT boot
	 * hit "already registered"; the event bridges, so a retry installed a second
	 * set and every query event was emitted twice; and the configs in the
	 * connection manager, where `add()` is a no-op on a name it knows, so a
	 * retry with corrected settings silently reopened the old ones.
	 *
	 * Everything here was created by THIS attempt, and every step is
	 * best-effort: a rollback that throws halfway leaves more behind than the
	 * failure it is undoing.
	 */
	async #rollbackBoot(
		successes: Array<{ name: string; conn: AsyncDatabaseConnection }>,
		config: AtlasDatabaseConfig,
		entries: Array<[string, unknown]>,
	): Promise<void> {
		// Imported here rather than taken as a parameter: a rollback must not
		// depend on how far the caller got.
		const dbServices = await import("./services/db.js");
		await this.#releaseMigrationSource();
		this.#detachBridges();
		await Promise.allSettled(successes.map((s) => s.conn.close()));
		dbServices.clearDatabaseConfig(config);
		for (const { name, conn } of successes) {
			dbServices.clearDb(conn);
			dbServices.unregisterConnection(name, conn);
		}
		await Promise.allSettled(
			entries.map(([name]) => dbServices.connectionManager().release(name)),
		);
		this.#connections.clear();
	}

	/**
	 * Detach the three event bridges.
	 *
	 * Installed BEFORE the pools open, so a connection failure left them in
	 * place; a retry installed a second set and every `db:query` reached the
	 * application twice.
	 */
	#detachBridges(): void {
		this.#dbQueryBridge?.();
		this.#dbQueryBridge = undefined;
		this.#queryPrinter?.();
		this.#queryPrinter = undefined;
		this.#unsafeBridge?.();
		this.#unsafeBridge = undefined;
		this.#connectionBridge?.();
		this.#connectionBridge = undefined;
	}

	async shutdown() {
		// Close every connection in parallel — same reasoning as boot. We use
		// `allSettled` so a single driver failing to close doesn't prevent the
		// rest from shutting down, BUT we surface the failures afterwards:
		//
		//   - the map is cleared unconditionally (the process is shutting down
		//     and we don't want to hand out closed handles)
		//   - any rejection is aggregated into a single `AggregateError` thrown
		//     at the end so supervisors / health-checks see a non-zero exit
		//     signal instead of a silent "everything is fine" shutdown
		// Give the migration name back first: `register` refuses a duplicate, so
		// a shutdown that keeps it leaves the next boot failing on "already
		// registered" with a runner holding a connection about to be closed.
		await this.#releaseMigrationSource();

		// Detach the db:query → emitter bridge so a re-boot doesn't double-emit.
		this.#dbQueryBridge?.();
		this.#dbQueryBridge = undefined;
		this.#queryPrinter?.();
		this.#queryPrinter = undefined;
		this.#unsafeBridge?.();
		this.#unsafeBridge = undefined;
		this.#connectionBridge?.();
		this.#connectionBridge = undefined;

		const named = [...this.#connections.entries()];
		const results = await Promise.allSettled(named.map(([, c]) => c.close()));
		this.#connections.clear();

		// Release the module-level singletons this provider populated at boot so a
		// re-boot starts clean and `db.*` can't dereference a now-closed handle.
		// `clearDb` is ownership-guarded, so clearing every connection only unbinds
		// the one still owning the singleton. Also drop the named-connection
		// registry entries (boot registered them), so `getConnection(name)` /
		// `BaseModel.connection` / `Factory.connection()` can't hand out a CLOSED
		// handle after shutdown.
		const { clearDatabaseConfig, clearDb, unregisterConnection } = await import(
			"./services/db.js"
		);
		const booted = this.app.config.get<AtlasDatabaseConfig>("database");
		if (booted) clearDatabaseConfig(booted);
		for (const [name, conn] of named) {
			clearDb(conn);
			unregisterConnection(name, conn);
		}
		clearCastRegistry();
		const errors = results
			.map((r, i) =>
				r.status === "rejected"
					? { name: named[i]?.[0] ?? "(unknown)", error: r.reason }
					: null,
			)
			.filter((x): x is { name: string; error: unknown } => x !== null);
		if (errors.length > 0) {
			const summary = errors
				.map((e) => `'${e.name}': ${String(e.error)}`)
				.join("; ");
			throw new AggregateError(
				errors.map((e) => e.error),
				`AtlasProvider: ${errors.length} connection(s) failed to close — ${summary}`,
			);
		}
	}

	async start() {
		// Boot-time schema verification (opt-in via `database.verifySchema`).
		// Runs AFTER boot so the default connection is open. Reconciles models
		// against the live DB and throws/warns on drift before requests serve.
		// It queries the catalog, so an inspection skips it for the same reason
		// boot does not open a pool.
		if (this.#isInspecting()) return;
		const config = this.app.config.get<AtlasDatabaseConfig>("database");
		const verify = config?.verifySchema;
		if (!verify || verify.entities.length === 0) return;
		const db = this.#connections.get(this.#defaultName);
		if (!db) return;
		const [{ verifySchema }, { getAtlasDialect }] = await Promise.all([
			import("./schema/SchemaCheck.js"),
			import("./query/native.js"),
		]);
		await verifySchema(verify.entities, db, getAtlasDialect(), {
			mode: verify.mode,
		});
	}
	async ready() {}

	/** Normalize the config into a `{ name → ConnectionConfig }` map + default name. */
	#resolveConnections(config: AtlasDatabaseConfig): {
		connections: Record<string, ConnectionConfig & { url: string }>;
		defaultName: string;
	} {
		if (config.connections && Object.keys(config.connections).length > 0) {
			// Normalize each block's URL from Lucid's `connection` key (alias of `url`).
			const connections: Record<string, ConnectionConfig & { url: string }> =
				{};
			for (const [name, block] of Object.entries(config.connections)) {
				const url = block.url ?? block.connection;
				if (!url) {
					throw new E_ATLAS_NO_URL([
						`[atlas] connection '${name}' has no URL — set 'url' (or Lucid's 'connection') in config.database.connections.${name}.`,
					]);
				}
				connections[name] = { ...block, url };
			}
			return {
				connections,
				// Lucid's `connection` (default selector); `default` is the alias.
				defaultName: config.connection ?? config.default ?? "primary",
			};
		}
		// Legacy single-connection shape — promote to multi-connection under
		// "primary". Carry EVERY top-level option through: dropping debug /
		// connectRetries / connectBackoffMs / connectTimeoutMs here silently
		// disabled retry/timeout/query-debug for anyone still on the flat config.
		// (Top-level `connection` is the default-selector, so the flat form's URL
		// comes from `url` only — Lucid's `connection`-as-URL is a nested-block key.)
		if (!config.url) {
			throw new E_ATLAS_NO_URL([
				"[atlas] no database URL — set 'url' at the top level, or use 'connections: { … }' with a per-connection 'url'/'connection'.",
			]);
		}
		return {
			connections: {
				primary: {
					url: config.url,
					poolMin: config.poolMin,
					poolMax: config.poolMax,
					pool: config.pool,
					pragmas: config.pragmas,
					debug: config.debug,
					connectRetries: config.connectRetries,
					connectBackoffMs: config.connectBackoffMs,
					connectTimeoutMs: config.connectTimeoutMs,
				},
			},
			defaultName: "primary",
		};
	}

	async #runMigrations(
		migrationsPath: string,
		url: string,
		db: AsyncDatabaseConnection,
		tableName: string | undefined,
		options?: { naturalSort?: boolean; disableTransactions?: boolean },
	): Promise<void> {
		const { existsSync } = await import("node:fs");
		if (!existsSync(migrationsPath)) return;
		await this.#buildRunner(
			migrationsPath,
			url,
			db,
			tableName,
			options,
		).migrate();
	}

	/**
	 * Hand atlas's runner to the framework's `migrations` registry.
	 *
	 * Best-effort by design: a host with no registry (an older ream, or another
	 * framework entirely) must still boot. atlas does not import `@c9up/ream`,
	 * so the registry is duck-typed here like every other host binding.
	 */
	async #registerMigrationSource(
		migrationsPath: string,
		url: string,
		db: AsyncDatabaseConnection,
		tableName: string | undefined,
		options?: { naturalSort?: boolean; disableTransactions?: boolean },
	): Promise<void> {
		const resolve = this.app.container.resolve;
		if (typeof resolve !== "function") return;

		let registry: unknown;
		try {
			registry = await resolve.call(this.app.container, "migrations");
		} catch {
			// No registry bound — an older ream. Booting still has to work; the
			// CLI is the one that reports it, where the user can act on it.
			return;
		}
		if (
			typeof registry !== "object" ||
			registry === null ||
			!("register" in registry) ||
			typeof registry.register !== "function"
		) {
			return;
		}

		const source = {
			name: "atlas",
			directory: migrationsPath,
			runner: this.#buildRunner(migrationsPath, url, db, tableName, options),
		};
		Reflect.apply(registry.register, registry, [source]);
		// Kept so shutdown can hand the name back. `register` refuses a
		// duplicate, so a provider that stops without releasing it leaves a
		// second boot in the same process failing on "already registered" — and
		// the CLI driving a runner that holds a closed connection.
		this.#migrationSource = source;
	}

	/** What this provider registered with the host's migration registry. */
	#migrationSource?: object;

	/** Give the migration name back, while it is still ours. */
	async #releaseMigrationSource(): Promise<void> {
		const source = this.#migrationSource;
		if (source === undefined) return;
		this.#migrationSource = undefined;
		const resolve = this.app.container.resolve;
		if (typeof resolve !== "function") return;
		try {
			const registry = await resolve.call(this.app.container, "migrations");
			const unregister: unknown =
				typeof registry === "object" && registry !== null
					? Reflect.get(registry, "unregister")
					: undefined;
			if (typeof unregister === "function") {
				Reflect.apply(unregister, registry, ["atlas", source]);
			}
		} catch {
			// No registry, or an older host without `unregister`: nothing to give
			// back, and a shutdown must not fail over it.
		}
	}

	/**
	 * Build the runner without running it.
	 *
	 * Split out of `#runMigrations` so the same runner can be handed to the
	 * `migrations` registry, where `ream migrate` drives it. Two constructions
	 * would be two chances for boot-time and CLI-time migrations to disagree
	 * about the table, the dialect or the sort.
	 */
	#buildRunner(
		migrationsPath: string,
		url: string,
		db: AsyncDatabaseConnection,
		tableName: string | undefined,
		options?: { naturalSort?: boolean; disableTransactions?: boolean },
	): MigrationRunner {
		const adapter: DatabaseAdapter = {
			execute: async (sql, params) => {
				await db.execute(sql, params);
			},
			query: <T>(sql: string, params?: unknown[]) => db.query<T>(sql, params),
			close: () => db.close(),
			// Thread the transactional path through so MigrationRunner takes the
			// atomic branch (a mid-migration failure rolls back both the SQL and the
			// `ream_migrations` bookkeeping row together). Without this, the runner
			// silently falls back to non-transactional execution.
			runInTransaction: async (batch) => db.runInTransaction(batch),
			// Managed interactive transaction, so this.defer() migrations run
			// atomically (schema + deferred + tracking committed together).
			transaction: db.transaction?.bind(db),
		};
		return new MigrationRunner(adapter, {
			migrationsDir: migrationsPath,
			dialect: dialectFromUrl(url),
			tableName,
			naturalSort: options?.naturalSort,
			disableTransactions: options?.disableTransactions,
		});
	}
}
