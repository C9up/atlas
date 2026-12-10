/**
 * ModelQuery — executable query builder for repositories.
 *
 * Like AdonisJS Lucid Model.query():
 *   repo.query().where('status', 'active').orderBy('created_at', 'desc').limit(10).exec()
 *
 * Builds SQL fluently and executes against the database connection.
 */

import { dateTimeAtlasAdapter } from "@c9up/chronos/atlas";
import type { QueryMeta } from "./adapters/NapiDbAdapter.js";
import {
	BaseEntity,
	type CherryPick,
	cherryPick,
	type DomainEvent,
	entityClassFrom,
	REPO_REF,
} from "./BaseEntity.js";
// Value import used only inside method bodies (preload hydration) — the
// BaseRepository ↔ ModelQuery cycle resolves at runtime, after both are defined.
import {
	assertNotPromise,
	BaseRepository,
	type DatabaseConnection,
	wrapAdapterError,
} from "./BaseRepository.js";
import {
	belongsToOwnerKey,
	columnAliasesToColumns,
	columnNameOf,
	columnOfProperty,
	defaultRelationForeignKey,
	ensureEntityMetadata,
	getColumnMetadata,
	getDateColumnConfig,
	getPrimaryKey,
	getRelationMetadata,
	hasSoftDeletes,
	type RelationMetadata,
	relationKeyColumn,
	relationKeyProperty,
	toISODateOnly,
} from "./decorators/entity.js";
import { fireHooks } from "./decorators/hooks.js";
import {
	E_ATLAS_COMPILE_EMPTY,
	E_ATLAS_CURSOR_ORDER_REQUIRED,
	E_ATLAS_EMPTY_UPDATE,
	E_ATLAS_HAS_ONE_MULTIPLE_ROWS,
	E_ATLAS_INTERNAL,
	E_ATLAS_INVALID_AGGREGATE,
	E_ATLAS_INVALID_ALIAS,
	E_ATLAS_INVALID_COMMENT,
	E_ATLAS_INVALID_CTE_NAME,
	E_ATLAS_INVALID_CURSOR,
	E_ATLAS_INVALID_GROUP_LIMIT,
	E_ATLAS_INVALID_JOIN,
	E_ATLAS_INVALID_JSON_PATH,
	E_ATLAS_INVALID_LOCK,
	E_ATLAS_INVALID_OPERATOR,
	E_ATLAS_INVALID_PLUCK,
	E_ATLAS_INVALID_RELATION,
	E_ATLAS_MULTIPLE_ROWS,
	E_ATLAS_QUERY_TIMEOUT,
	E_ATLAS_SUBQUERY_ALIAS,
	E_ATLAS_THROUGH_KEY_NOT_UNIQUE,
	E_ATLAS_UNDEFINED_BINDING,
	E_ATLAS_UNKNOWN_SCOPE,
	E_ROW_NOT_FOUND,
	E_STRICT_MODE,
	E_UNDEFINED_RELATIONSHIP,
	E_UNSAFE_IDENTIFIER,
} from "./errors.js";
import { getNamingStrategy } from "./naming/NamingStrategy.js";
import {
	type AggregateColumns,
	type AggregateColumnsMap,
	aggregateTargets,
} from "./query/aggregates.js";
import { DmlBuilder, type DmlChainHooks } from "./query/DmlBuilder.js";
import {
	assertCounterAmount,
	assertRowCount,
	normalizePage,
} from "./query/guards.js";
import {
	type CompiledStatement,
	compiledStatement,
	interpolateQuery,
} from "./query/interpolate.js";
import {
	type AtlasDialect,
	assertTransactionDialect,
	betweenBounds,
	CounterChange,
	checkArithmeticTailNative,
	compileStatementNative,
	type DialectName,
	type GroupByTerm,
	getAtlasDialect,
	normalizeDialect,
	type OrderByTerm,
	rawForDialect,
	tagGroupBy,
	tagOrderBy,
} from "./query/native.js";
import { comparisonTail, negateOperator } from "./query/operators.js";
import { RawSql, RefSql } from "./query/QueryBuilder.js";
import { snakeToCamel } from "./utils/casing.js";

/**
 * Comparison operators allowed in `whereExpr`'s raw 4-arg form (where
 * `op` is interpolated into SQL rather than parameterized). Kept tight
 * to operators that take a single bound `?` value — IN / IS NULL etc.
 * have no place in this helper.
 */
const WHEREEXPR_OPERATORS = new Set<string>([
	"=",
	"!=",
	"<>",
	">",
	">=",
	"<",
	"<=",
	"LIKE",
	"NOT LIKE",
]);

/**
 * Operators a pivot filter accepts. The lazy `related().query()` path renders
 * the operator into its EXISTS fragment, so it is allow-listed here for both
 * pivot paths alike: `wherePivot('a', '= 1 OR 1=1 OR x =', 0)` used to reach
 * the SQL and uncorrelate the EXISTS from its parent.
 */
const PIVOT_OPERATORS = new Set<string>([
	...WHEREEXPR_OPERATORS,
	"IN",
	"NOT IN",
	"IS NULL",
	"IS NOT NULL",
]);

type PreloadCallback = (query: ModelQuery<BaseEntity>) => void;

/**
 * A constraint a repository applies to every query it runs, and to every query
 * its relations run: the related table of a preload (nested ones included), the
 * pivot of a many-to-many, the intermediate table of a through relation, the
 * subqueries of `whereHas` / `withCount`, and the `load()` / `related()` of the
 * entities the repository hydrated.
 *
 * It receives a query on `table` and adds WHERE constraints to it; anything
 * else it sets is ignored. It runs each time a query compiles, so it reads the
 * state of that moment (a tenant held in async context, say), and it may throw
 * to refuse a query outright. A table the constraint does not concern is left
 * alone by returning without adding anything.
 *
 * Its constraints are ANDed, in their own parentheses, with the query's: an
 * `orWhere` the caller chains cannot reach past them.
 */
export type QueryScope = (query: ModelQuery<BaseEntity>, table: string) => void;

/** The pivot lookup of a lazy many-to-many query on a scoped repository. */
export interface ScopedPivot {
	/** Pivot table, schema-qualified or not. */
	table: string;
	/** Pivot column holding the parent's key. */
	foreignKey: string;
	/** Pivot column holding the related row's key. */
	otherKey: string;
	/** `relatedTable.relatedKey`, matched against `otherKey`. */
	relatedColumn: string;
	/** The parent's key, read when the query compiles. */
	parentId: () => unknown;
	/** `?`, or `?::<type>` where Postgres needs the parent key's type spelled out. */
	parentPlaceholder: string;
}

/** Hydrator of a query built only to collect constraints; it never runs. */
function neverHydrated(): BaseEntity {
	throw new E_ATLAS_INTERNAL([
		"atlas: a scope query is compiled, never executed",
	]);
}

/**
 * The caller's `wheres` ANDed with the `guards` the framework adds itself (a
 * relation's key, a scope, the soft-delete filter). The caller's clauses are
 * taken as ONE parenthesised group whenever one of them is joined by `OR`, so
 * that `OR` cannot reach past a guard: flat, `a OR b AND guard` reads as
 * `a OR (b AND guard)`. A list of ANDed clauses is left flat, which is the
 * same statement. `alwaysGroup` keeps the scope's historical shape (both
 * sides grouped). Unchanged when there is no guard.
 */
function guarded(
	wheres: readonly WhereClause[],
	guards: readonly WhereClause[],
	alwaysGroup: boolean,
): WhereClause[] {
	if (guards.length === 0) return [...wheres];
	const out: WhereClause[] = [];
	if (wheres.length > 0) {
		const joinsByOr = wheres.some((w, i) => i > 0 && w.type === "or");
		if (alwaysGroup || joinsByOr)
			out.push({ type: "and", kind: "group", conditions: [...wheres] });
		else out.push(...wheres);
	}
	// A guard is ANDed, whatever type it was recorded with: a framework
	// constraint is never an alternative to the caller's clauses.
	for (const g of guards) out.push({ ...g, type: "and" });
	return out;
}

type ColumnResolver = (column: string) => string;
/**
 * Lower a value bound for a given property to its DB form — mirrors
 * `BaseRepository.#applyPrepare` (a `@column.dateTime` DateTime → ISO string, a
 * `@Column({ prepare })` adapter runs). Threaded into ModelQuery so the fluent
 * `update()` / WHERE paths don't bypass prepare the way direct repo writes don't.
 */
type ValuePreparer = (column: string, value: unknown) => unknown;

/**
 * Column resolver for an ARBITRARY entity class, honouring `@Column({ columnName })`
 * and the model naming strategy. Used to build correlated/preload subqueries on a
 * RELATED model so their WHERE/join columns resolve like a direct query would.
 */
function buildColumnResolver(
	entityClass: new () => BaseEntity,
): ColumnResolver {
	const map = new Map<string, string>();
	for (const col of getColumnMetadata(entityClass)) {
		const db = columnNameOf(entityClass, col);
		map.set(col.propertyKey, db);
		map.set(db, db);
	}
	return (col) =>
		map.get(col) ?? getNamingStrategy(entityClass).columnName(col);
}

/**
 * Value preparer for an ARBITRARY entity class — mirrors `BaseRepository.#applyPrepare`
 * (a `@column.dateTime` DateTime → ISO, a `@Column({ prepare })` adapter runs). So a
 * preload/whereHas constraint on a RELATED model prepares its values like a direct query.
 */
function buildValuePreparer(entityClass: new () => BaseEntity): ValuePreparer {
	const prepares = new Map<
		string,
		(v: unknown, attribute?: string, model?: unknown) => unknown
	>();
	// Reverse map (db column → property) so a caller passing a DB name or an
	// explicit `columnName` (e.g. preload/whereHas constraint on `published_at`)
	// still routes through the property-keyed prepare/date maps — mirrors
	// BaseRepository.#applyPrepare.
	const byDbName = new Map<string, string>();
	for (const col of getColumnMetadata(entityClass)) {
		if (col.prepare) prepares.set(col.propertyKey, col.prepare);
		byDbName.set(columnNameOf(entityClass, col), col.propertyKey);
	}
	const dateCols = getDateColumnConfig(entityClass);
	return (key, value) => {
		const prop = byDbName.get(key) ?? key;
		const p = prepares.get(prop);
		// Query-builder value transform — no model instance, but the attribute is
		// known (Adonis Lucid signature: value, attribute, model).
		if (p) return p(value, prop, undefined);
		const dateCol = dateCols[prop];
		if (dateCol && value != null) {
			const iso =
				value instanceof Date
					? value.toISOString()
					: dateTimeAtlasAdapter.prepare(value);
			// Same narrowing as the repository write path: a date-only column
			// stores a date, matching Lucid's `@column.date()`.
			return dateCol.dateOnly && typeof iso === "string"
				? toISODateOnly(iso)
				: iso;
		}
		return value;
	};
}

/** Structural (cross-realm-safe) check for a value exposing `toISO()` — a Chronos/Luxon DateTime. */
function joinValueHasToISO(v: unknown): v is { toISO(): string } {
	return (
		typeof v === "object" &&
		v !== null &&
		"toISO" in v &&
		typeof v.toISO === "function"
	);
}

/**
 * Universal type-lowering for a JOIN `onVal`/`andOnVal`/`orOnVal` bound value:
 * `Date`/`DateTime` → ISO string. Unlike the model value-preparer this applies NO
 * column-specific `@Column({ prepare })` adapter, so a FOREIGN join column can't
 * borrow the root model's adapter for a same-named column on a different table
 * (Knex binds join values model-agnostically; we add only safe universal
 * serialization so a DateTime still lowers to ISO like `where()`).
 */
function lowerJoinValue(value: unknown): unknown {
	if (value instanceof Date) return value.toISOString();
	if (joinValueHasToISO(value)) return value.toISO();
	return value;
}

/**
 * Does a join column's table reference (`ref`) denote the root model's own table
 * (`modelTable`)? The match is ASYMMETRIC: a reference may OMIT the schema the
 * model declares (default schema) — `orders` matches a `public.orders` model — but
 * it may NOT ADD qualification the model doesn't claim. So a `public.orders` model
 * accepts `orders.col`, while an unqualified `orders` model rejects
 * `archive.orders.col` (a different schema the model never named) — keeping it
 * foreign so the root model's `@Column` adapters aren't misapplied to it.
 */
function sameTableRef(ref: string, modelTable: string): boolean {
	const rs = ref.split(".");
	const ms = modelTable.split(".");
	// The reference cannot be MORE qualified than the model (it can only drop the
	// schema, never assert a new one) — otherwise treat it as a foreign table.
	if (rs.length > ms.length) return false;
	for (let i = 1; i <= rs.length; i++) {
		if (rs[rs.length - i] !== ms[ms.length - i]) return false;
	}
	return true;
}

/** Per-preload-relation locals shared by the resolver helpers. Built once per relation, then passed by ref. */
interface PreloadContext {
	relation: RelationMetadata;
	relationName: string;
	relatedClass: new () => BaseEntity;
	relatedTable: string;
	relatedPk: string;
	hydrate: (row: Record<string, unknown>) => BaseEntity;
	runInQuery: (
		table: string,
		column: string,
		values: unknown[],
		owner?: new () => BaseEntity,
	) => Promise<Record<string, unknown>[]>;
	/**
	 * Relation-aware query — applies `relation.onQuery` + the user preload
	 * callback before executing. Use for the primary related-row fetch; use
	 * `runInQuery` for auxiliary fetches (e.g. the intermediate hop of a
	 * through relation or the pivot lookup of a m2m) where filters don't apply.
	 */
	runRelationQuery: (
		column: string,
		values: unknown[],
	) => Promise<Record<string, unknown>[]>;
	nestedCallback: PreloadCallback | undefined;
	/**
	 * Set once `runRelationQuery` ran: the related model's `afterFetch` fires
	 * only for a query that was made, as `beforeFetch` did.
	 */
	fetched: boolean;
}

type SoftDeleteScope = "default" | "with-trashed" | "only-trashed";

/** Set an empty relation value on every parent and return no related rows. */
function assignEmptyRelation(
	entities: BaseEntity[],
	relationName: string,
	single: boolean,
): BaseEntity[] {
	for (const e of entities) e.setProp(relationName, single ? null : []);
	return [];
}

/**
 * Map each intermediate row's `secondLocal` key to its parent id (`firstKey`).
 * Throws when two intermediate rows share a key but point at different parents
 * — a non-unique `secondLocalKey` would otherwise silently drop data.
 */
function buildThroughToParent(
	throughRows: Record<string, unknown>[],
	secondLocal: string,
	firstKey: string,
	err: {
		relationName: string;
		throughTable: string;
		throughClass: string;
		throughPk: string;
	},
): Map<unknown, unknown> {
	const throughToParent = new Map<unknown, unknown>();
	for (const row of throughRows) {
		const key = row[secondLocal];
		if (
			throughToParent.has(key) &&
			throughToParent.get(key) !== row[firstKey]
		) {
			throw new E_ATLAS_THROUGH_KEY_NOT_UNIQUE([
				err.relationName,
				String(key),
				err.throughTable,
				err.throughClass,
				err.throughPk,
			]);
		}
		throughToParent.set(key, row[firstKey]);
	}
	return throughToParent;
}

/** A standard column predicate (column OP value). */
interface StandardWhere {
	type: "and" | "or";
	column: string;
	operator: string;
	value: unknown;
}

/** A raw SQL fragment with `?` bindings — kind-tagged for the Rust compiler. */
interface RawWhere {
	type: "and" | "or";
	kind: "raw";
	sql: string;
	bindings: unknown[];
}

/**
 * A JSON predicate — path comparison or containment. The column is a quoted
 * identifier; the path and value cross the boundary as bound params. Mirrors
 * the Rust `json` WHERE kind.
 */
interface JsonWhere {
	type: "and" | "or";
	kind: "json";
	jsonOp: "path" | "superset" | "subset" | "equals";
	column: string;
	negated: boolean;
	path?: string;
	operator?: string;
	value: unknown;
}

/** An EXISTS / NOT EXISTS correlated subquery — used by whereHas / doesntHave. */
interface ExistsWhere {
	type: "and" | "or";
	kind: "exists";
	negated: boolean;
	subquery: SelectSpec;
}

/** Parenthesised group of WHERE conditions — built via `where(cb)` / `whereNot(cb)`. */
interface GroupWhere {
	type: "and" | "or";
	kind: "group";
	conditions: WhereClause[];
	/** `whereNot(cb)` wraps the group in `NOT (…)` (honoured by the Rust compiler). */
	negated?: boolean;
}

/** `col IN (SELECT ...)` / `col NOT IN (SELECT ...)` — built via `whereIn(col, subQ)`. */
interface InSubWhere {
	type: "and" | "or";
	kind: "inSub";
	column: string;
	negated: boolean;
	subquery: SelectSpec;
}

/** Shape of the spec object sent to the Rust compiler. Shared by root + sub queries. */
interface HavingClause {
	column: string;
	operator: string;
	value: unknown;
	type: "and" | "or";
}

/** A raw SQL HAVING fragment with `?` bindings — kind-tagged for the Rust compiler. */
interface HavingRawClause {
	kind: "raw";
	sql: string;
	bindings: unknown[];
	type: "and" | "or";
}

/** The callback form of having(): its clauses are parenthesised as one group. */
interface HavingGroupClause {
	kind: "group";
	conditions: HavingEntry[];
	type: "and" | "or";
}

/** `[NOT] EXISTS (subquery)` in HAVING. */
interface HavingExistsClause {
	kind: "exists";
	negated: boolean;
	subquery: SelectSpec;
	type: "and" | "or";
}

type HavingEntry =
	| HavingClause
	| HavingRawClause
	| HavingGroupClause
	| HavingExistsClause;

/** A compiled CTE (`WITH name AS (...)`) — the sub-select is pre-compiled to SQL + params. */
interface CteSpec {
	name: string;
	sql: string;
	params: unknown[];
	/** One recursive CTE makes the whole WITH clause recursive — see `withRecursive`. */
	recursive?: boolean;
	/**
	 * `true` → AS MATERIALIZED, `false` → AS NOT MATERIALIZED, `null` →
	 * planner's choice. Null rather than absent because this crosses the NAPI
	 * boundary, where serde reads a missing key and an explicit null alike.
	 */
	materialized?: boolean | null;
}

/**
 * A compiled set-operation branch — pre-compiled to SQL + params. Still named
 * `UnionSpec` (and sent under `unions`) because that wire field predates
 * INTERSECT/EXCEPT; renaming it would break the contract for no gain.
 */
interface UnionSpec {
	sql: string;
	params: unknown[];
	all: boolean;
	/** Defaults to `union` when absent/null, keeping the pre-existing wire format. */
	op?: "union" | "intersect" | "except" | null;
}

interface SubqueryProjection {
	alias: string;
	subquery: SelectSpec;
}

interface SelectSpec {
	kind: "select";
	table: string;
	select: string[];
	selectSubqueries: SubqueryProjection[];
	wheres: WhereClause[];
	orderBy: object[];
	groupBy: object[];
	having: HavingEntry[];
	limit: number | null;
	offset: number | null;
	distinct: boolean;
	distinctOn: string[];
	ctes: CteSpec[];
	unions: UnionSpec[];
	/** JOIN fragments; each carries its own `?`-style bound params (e.g. `onVal`). */
	joins: Array<{ sql: string; params: unknown[] }>;
	/** Verbatim SELECT fragments with their own params — `select(raw)` / `select(subquery.as())`. */
	selectRaw?: Array<{ sql: string; params: unknown[] }>;
	/** Composite lock clause, e.g. `FOR UPDATE`, `FOR NO KEY UPDATE SKIP LOCKED`. */
	lockMode: string | null;
}

/** `(col1, col2) IN ((v11, v12), …)` / NOT IN — built via `whereIn([cols], [rows])`. */
interface InTupleWhere {
	type: "and" | "or";
	kind: "inTuple";
	columns: string[];
	rows: unknown[][];
	negated: boolean;
}

type WhereClause =
	| StandardWhere
	| RawWhere
	| ExistsWhere
	| GroupWhere
	| InSubWhere
	| InTupleWhere
	| JsonWhere;

type WhereCallback = (q: ModelQuery<BaseEntity>) => void;

/** The lazy write a model query hands out; it binds to a transaction like the query. */
type ModelDmlBuilder = DmlBuilder<
	number | Record<string, unknown>[],
	DatabaseConnection
>;

/** The grouped form of having(): the callback adds the clauses to parenthesise. */
type HavingCallback = (q: ModelQuery<BaseEntity>) => void;

/** A compound-query (union/intersect/except) arg — a query OR a callback building one. */
type UnionArg = ModelQuery<BaseEntity> | ((q: ModelQuery<BaseEntity>) => void);

/**
 * Process-wide strict mode flag. When enabled, `whereRaw()`, `joinRaw()`,
 * `havingRaw()` and the repository's `raw()` throw unconditionally — forcing every
 * call site to use the typed `whereExpr()` / `joinOn()` / `having()` / structured
 * builder paths. The connection-level `db.from()` / `db.table()` builder is
 * gated the same way. `db.rawQuery()` and the connection's `query()` /
 * `execute()` stay available as the explicit, parameterised break-glass. Intended for prod hardening on apps
 * that can't audit every call site manually.
 *
 * Enable via:
 *   - `setAtlasStrictMode(true)` at app bootstrap
 *   - `ATLAS_STRICT=1` environment variable (picked up lazily on first call)
 *
 * Framework-internal call sites that legitimately need raw SQL (relation
 * resolvers, preload join predicates) bypass strict mode via the private
 * `__internal: true` flag on the call — not exposed in the public types.
 */
let atlasStrictMode: boolean | undefined;

/** Enable or disable Atlas strict mode. When enabled, whereRaw/joinRaw/havingRaw throw in user code. */
export function setAtlasStrictMode(enabled: boolean): void {
	atlasStrictMode = enabled;
}

/** Current strict mode state — lazy env var read on first access. */
export function isAtlasStrictMode(): boolean {
	if (atlasStrictMode === undefined) {
		atlasStrictMode =
			process.env.ATLAS_STRICT === "1" || process.env.ATLAS_STRICT === "true";
	}
	return atlasStrictMode;
}

/**
 * Module-local escape hatch. Framework internal code (relation proxies,
 * preload resolvers) sets this to `true` around a section where it legitimately
 * needs to call whereRaw/joinRaw. Reset to `false` in a `finally` block.
 * Not exposed from the package barrel — only accessible to files in this module.
 */
let atlasInternalBypass = false;
export function runWithAtlasInternalBypass<T>(fn: () => T): T {
	const prev = atlasInternalBypass;
	atlasInternalBypass = true;
	try {
		return fn();
	} finally {
		atlasInternalBypass = prev;
	}
}
function isInternalBypass(): boolean {
	return atlasInternalBypass;
}

/**
 * The strict-mode gate every raw SQL entry point goes through — the model
 * query and the connection-level `db.from()`/`db.table()` builder alike.
 * A `db.ref()` identifier is not raw SQL and is checked by the callers.
 */
export function assertRawSqlAllowed(method: string): void {
	if (isAtlasStrictMode() && !isInternalBypass()) {
		throw new E_STRICT_MODE(
			`${method}() is disabled in Atlas strict mode. ` +
				"Use whereExpr() or a structured builder method instead. " +
				"Call setAtlasStrictMode(false) at bootstrap if you truly need raw SQL.",
		);
	}
}

/**
 * Multi-condition join builder passed to innerJoin/leftJoin/rightJoin callbacks.
 * `on`/`andOn`/`orOn` join two COLUMNS; `onVal`/`andOnVal`/`orOnVal` join a column
 * to a bound VALUE (AdonisJS/Knex parity) — the value flows through the join-params
 * channel into the compiled parameter list.
 */
interface JoinPartMQ {
	kind: "and" | "or";
	left?: string;
	operator?: string;
	right?: string;
	value?: { v: unknown };
	values?: unknown[];
	notIn?: boolean;
	between?: [unknown, unknown];
	notBetween?: boolean;
	nullOp?: "IS NULL" | "IS NOT NULL";
	exists?: { sql: string; params: unknown[]; not: boolean };
}

interface JoinBuilder {
	/** Accumulated `ON` parts — column-to-column, column-to-value, IN, BETWEEN, NULL, EXISTS. */
	parts: JoinPartMQ[];
	on(left: string, right: string): JoinBuilder;
	on(left: string, operator: string, right: string): JoinBuilder;
	andOn(left: string, right: string): JoinBuilder;
	andOn(left: string, operator: string, right: string): JoinBuilder;
	orOn(left: string, right: string): JoinBuilder;
	orOn(left: string, operator: string, right: string): JoinBuilder;
	onVal(left: string, value: unknown): JoinBuilder;
	andOnVal(left: string, value: unknown): JoinBuilder;
	orOnVal(left: string, value: unknown): JoinBuilder;
	/** `ON col IN (?, ?)` (Lucid/Knex `onIn`). */
	onIn(left: string, values: unknown[]): JoinBuilder;
	/** `ON col NOT IN (?, ?)` (Lucid/Knex `onNotIn`). */
	onNotIn(left: string, values: unknown[]): JoinBuilder;
	/** `ON col IS NULL` (Lucid/Knex `onNull`). */
	onNull(left: string): JoinBuilder;
	/** `ON col IS NOT NULL` (Lucid/Knex `onNotNull`). */
	onNotNull(left: string): JoinBuilder;
	/** `ON col BETWEEN ? AND ?` — inclusive (Lucid/Knex `onBetween`). */
	onBetween(left: string, range: readonly [unknown, unknown]): JoinBuilder;
	/** `ON col NOT BETWEEN ? AND ?` (Lucid/Knex `onNotBetween`). */
	onNotBetween(left: string, range: readonly [unknown, unknown]): JoinBuilder;
	/** `ON EXISTS (subquery)` — a builder or a callback (Lucid/Knex `onExists`). */
	onExists(subquery: UnionArg): JoinBuilder;
	/** `ON NOT EXISTS (subquery)` (Lucid/Knex `onNotExists`). */
	onNotExists(subquery: UnionArg): JoinBuilder;
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
	return typeof value === "object" && value !== null && !Array.isArray(value);
}

/** Offset-based paginator (Story 29.10). */
export class Paginator<T> {
	readonly items: T[];
	readonly meta: {
		total: number;
		perPage: number;
		currentPage: number;
		pageName: string;
		lastPage: number;
		firstPage: number;
	};
	#baseUrl?: string;
	#queryString: Record<string, unknown> = {};
	#metaKeys?: Record<string, string>;

	/**
	 * `base.pageName` is the query-string key that carries the page number in
	 * the URLs this paginator builds (Lucid `paginate(page, perPage, pageName)`).
	 * Two lists on one page each take their own, e.g. `users_page` and
	 * `posts_page`. Defaults to `page`.
	 */
	constructor(
		items: T[],
		base: {
			total: number;
			perPage: number;
			currentPage: number;
			pageName?: string;
		},
		metaKeys?: Record<string, string>,
	) {
		this.items = items;
		const lastPage = Math.max(1, Math.ceil(base.total / base.perPage));
		this.meta = {
			total: base.total,
			perPage: base.perPage,
			currentPage: base.currentPage,
			pageName: base.pageName ?? "page",
			lastPage,
			firstPage: 1,
		};
		this.#metaKeys = metaKeys;
	}

	all(): T[] {
		return this.items;
	}

	// Top-level numeric accessors (AdonisJS Lucid paginator) — the same values
	// carried in `.meta`, exposed directly on the instance for convenience.
	/** Total row count across all pages. */
	get total(): number {
		return this.meta.total;
	}
	/** Rows per page. */
	get perPage(): number {
		return this.meta.perPage;
	}
	/** The current page number. */
	get currentPage(): number {
		return this.meta.currentPage;
	}
	/** The query-string key carrying the page number (Lucid `pageName`). */
	get pageName(): string {
		return this.meta.pageName;
	}
	/** The last page number. */
	get lastPage(): number {
		return this.meta.lastPage;
	}
	/** The first page number (always 1). */
	get firstPage(): number {
		return this.meta.firstPage;
	}

	/** True when there is more than one page of results (AdonisJS `hasPages`). */
	get hasPages(): boolean {
		return this.meta.lastPage > 1;
	}

	/** True when there is at least one more page after the current one (AdonisJS `hasMorePages`). */
	get hasMorePages(): boolean {
		return this.meta.currentPage < this.meta.lastPage;
	}

	/**
	 * Lucid `paginator.serialize(cherryPick)`: each entity row goes through its
	 * own serializer (`row.serialize(cherryPick)`), so `serializeAs`, column
	 * `serialize` functions and hidden columns apply. Reading `item[field]`
	 * off the instance handed out `serializeAs: null` columns by name.
	 */
	serialize(cherryPickOptions?: CherryPick): {
		data: unknown[];
		meta: Record<string, unknown>;
	} {
		const data = this.items.map((item) => {
			if (item instanceof BaseEntity) return item.serialize(cherryPickOptions);
			if (cherryPickOptions && isPlainObject(item)) {
				return cherryPick(item, cherryPickOptions);
			}
			return item;
		});
		// Same meta shape as toJSON — snake_case keys via the naming strategy's
		// paginationMetaKeys, plus page URLs when a baseUrl is set.
		return { data, meta: this.#buildMeta() };
	}

	baseUrl(url: string): this {
		this.#baseUrl = url;
		return this;
	}
	queryString(qs: Record<string, unknown>): this {
		this.#queryString = qs;
		return this;
	}

	/**
	 * Build the URL for a page number, honouring `baseUrl` + `queryString`.
	 * Returns `''` when no `baseUrl` was set (AdonisJS `getUrl`).
	 */
	getUrl(page: number): string {
		if (!this.#baseUrl) return "";
		const params = new URLSearchParams();
		for (const [k, v] of Object.entries(this.#queryString))
			params.set(k, String(v));
		params.set(this.meta.pageName, String(page));
		return `${this.#baseUrl}?${params.toString()}`;
	}

	/** URL of the next page, or `null` when on the last page (AdonisJS `getNextPageUrl`). */
	getNextPageUrl(): string | null {
		return this.hasMorePages ? this.getUrl(this.meta.currentPage + 1) : null;
	}

	/** URL of the previous page, or `null` when on the first page (AdonisJS `getPreviousPageUrl`). */
	getPreviousPageUrl(): string | null {
		return this.meta.currentPage > 1
			? this.getUrl(this.meta.currentPage - 1)
			: null;
	}

	/** URLs for an inclusive page range, clamped to `[1, lastPage]` (AdonisJS `getUrlsForRange`). */
	getUrlsForRange(
		start: number,
		end: number,
	): Array<{ page: number; url: string; isActive: boolean }> {
		const lo = Math.max(1, start);
		const hi = Math.min(this.meta.lastPage, end);
		const range: Array<{ page: number; url: string; isActive: boolean }> = [];
		for (let page = lo; page <= hi; page++)
			range.push({
				page,
				url: this.getUrl(page),
				isActive: page === this.meta.currentPage,
			});
		return range;
	}

	/**
	 * Build the serialized `meta` object: the raw camelCase fields plus page URLs
	 * (when a baseUrl is set), remapped through the naming strategy's
	 * `paginationMetaKeys` — snake_case by default (AdonisJS Lucid parity).
	 * Shared by {@link toJSON} and {@link serialize} so they never diverge.
	 */
	#buildMeta(): Record<string, unknown> {
		const raw: Record<string, unknown> = { ...this.meta };
		if (this.#baseUrl) {
			raw.firstPageUrl = this.getUrl(1);
			raw.lastPageUrl = this.getUrl(this.meta.lastPage);
			const next = this.getNextPageUrl();
			const prev = this.getPreviousPageUrl();
			if (next) raw.nextPageUrl = next;
			if (prev) raw.previousPageUrl = prev;
		}
		const keys = this.#metaKeys;
		if (!keys) return raw;
		const meta: Record<string, unknown> = {};
		for (const [k, v] of Object.entries(raw)) meta[keys[k] ?? k] = v;
		return meta;
	}

	toJSON(): {
		data: unknown[];
		meta: Record<string, unknown>;
	} {
		return { data: this.items, meta: this.#buildMeta() };
	}
}

/** Safe deep-clone for clause containers. `structuredClone` handles the shapes we use. */
function structuredCloneSafe<T>(value: T): T {
	return structuredClone(value);
}

/**
 * What {@link ModelQuery.pojo} hands back: awaitable for the rows, and
 * chainable into `first()`.
 *
 * NAMED DEVIATION — Lucid's `pojo()` is a flag on the builder
 * (`pojo(): this`), so the whole builder surface stays available after it.
 * Ours is a terminal view: awaitable for the rows, chainable into `first()`.
 * Put `.pojo()` last; a chain in the other order fails to compile.
 *
 * The obstacle is a type cycle, not effort. A view whose fluent methods are
 * derived from `ModelQuery` needs to map over it — but `ModelQuery.pojo()`
 * returns the view, so resolving one requires the other (TS2310 / TS2456).
 * A wrapper cannot break that; the way out is a second type parameter on the
 * class, `ModelQuery<T, R = never>`, which is Lucid's flag expressed in types.
 * Until then this stays a deviation to close, not an exception to keep.
 */
export interface PojoQuery<R> extends PromiseLike<R[]> {
	/** The first row, or `null`. */
	first(): Promise<R | null>;
}

export class ModelQuery<T extends BaseEntity> {
	#tableName: string;
	#db: DatabaseConnection;
	#hydrateFn: (row: Record<string, unknown>) => T;
	#entityClass: new () => T;
	#resolveColumn: ColumnResolver;
	#softDeletes: boolean;
	#softScope: SoftDeleteScope = "default";
	#wheres: WhereClause[] = [];
	/**
	 * The constraints the framework adds itself — a relation's key, the
	 * correlation of a `whereHas()` / `withCount()` sub-query, the parent keys
	 * of a preload. Kept apart from {@link #wheres} so the caller's clauses are
	 * ANDed with them as one group (see `guarded`), and `clearWhere()` cannot
	 * drop them.
	 */
	#constraints: WhereClause[] = [];
	/**
	 * The groups {@link wrapExisting} closed, oldest first. Each one, and the
	 * clauses chained after the last, compiles in its own parentheses.
	 */
	#wrapped: WhereClause[][] = [];
	#orderBys: OrderByTerm[] = [];
	/**
	 * Columns named by `select()`. Empty until something names one: `*` is a
	 * FALLBACK computed at build time, never an initial state — the same rule
	 * DatabaseQueryBuilder applies. Held as a state, the star survived a
	 * projection pushed into {@link #selectRaw} and compiled to
	 * `SELECT *, COUNT(*) AS total`, which Postgres rejects.
	 */
	#select: string[] = [];
	#limit?: number;
	/** Top-N-per-parent limit for a has-many preload (Lucid `groupLimit`). */
	#groupLimit?: number;
	/** ORDER BY for the per-parent window (Lucid `groupOrderBy`). */
	#groupOrderBy?: { column: string; direction: "asc" | "desc" };
	#offset?: number;
	#preloads = new Map<string, PreloadCallback | undefined>();
	// Per-query row transformers (Adonis Lucid `rowTransformer`). Stored via a
	// method-signature wrapper (not a bare `(row: T) => void` property) so T stays
	// in a bivariant position — a function-typed property would force ModelQuery<T>
	// invariant and break the `this: ModelClass<T>` bound on every static finder.
	#rowTransformers: Array<{ run(row: T): void }> = [];
	/** Correlated subquery projections (withCount / withAggregate). */
	#selectSubqueries: SubqueryProjection[] = [];
	/** Raw / subquery SELECT fragments carrying their own params (Lucid `select(raw)`, `select(subquery.as())`). */
	#selectRaw: Array<{ sql: string; params: unknown[] }> = [];
	/** Caller-facing statement timeout in ms (Lucid `timeout(ms)`), applied via a race in exec. */
	#timeoutMs?: number;
	/** `timeout(ms, { cancel: true })` — also apply a SERVER-side statement timeout. */
	#cancelTimeout = false;
	/** Columns from a chainable `.returning(...)` on a lazy DML builder. */
	#dmlReturning: string[] = [];
	/** Alias stored by `.as()` — consumed when this query is used as a withCount/withAggregate sub-builder. */
	#subqueryAlias?: string;
	/** Raw JOIN fragments — Story 29.4. */
	#joins: Array<{ sql: string; params: unknown[] }> = [];
	/** Row lock base mode — Story 30.8. */
	#lockMode:
		| "FOR UPDATE"
		| "FOR SHARE"
		| "FOR NO KEY UPDATE"
		| "FOR KEY SHARE"
		| null = null;
	/** Optional lock modifier (SKIP LOCKED / NOWAIT), composed onto {@link #lockMode}. */
	#lockModifier: "SKIP LOCKED" | "NOWAIT" | null = null;
	/** Context threaded onto every hydrated instance's `$sideloaded` — AdonisJS `sideload`. */
	#sideloaded: Record<string, unknown> | null = null;
	/** Per-query debug flag — Story 29.11. */
	#debugFlag = false;
	/** Metadata attached to the db:query event (Adonis Lucid `reporterData`). */
	#reporterData?: Record<string, unknown>;
	/** SQL comments prepended to the compiled query (Lucid/Knex `comment`). */
	#comments: string[] = [];
	/** Distinct flag — Story 29.5. */
	#distinct = false;
	#distinctOn: string[] = [];
	/** GROUP BY columns (Lucid parity). */
	#groupBy: GroupByTerm[] = [];
	/** HAVING clauses — structured + raw (Lucid parity). */
	#having: HavingEntry[] = [];
	/** CTEs registered via `.with()` (Lucid parity). */
	#ctes: Array<{
		name: string;
		query: ModelQuery<BaseEntity>;
		recursive?: boolean;
		materialized?: boolean;
		columns?: string[];
	}> = [];
	/** UNION / UNION ALL branches (Lucid parity). */
	#unions: Array<{
		query: ModelQuery<BaseEntity>;
		all: boolean;
		op?: "union" | "intersect" | "except";
	}> = [];
	/** m2m pivot-table WHERE constraints — applied to the pivot lookup, not the related query. */
	#pivotWheres: Array<{
		column: string;
		operator: string;
		value: unknown;
		/** AND/OR within the parenthesised pivot-filter group — see `#runInQuery`. */
		type: "and" | "or";
	}> = [];
	/** Extra pivot columns requested at query time (Lucid `pivotColumns([...])`). */
	#extraPivotColumns: string[] = [];
	/**
	 * Deferred builder for a lazy m2m `related().query()` EXISTS predicate. Set by
	 * the relation proxy's scoped query; invoked at `#buildSpec()` time with the
	 * CURRENT `#pivotWheres` so `.wherePivot()` calls added AFTER the proxy handed
	 * back the query still fold into the pivot EXISTS (a flat `whereRaw` at proxy
	 * time would freeze the predicate before those calls and silently drop them).
	 */
	#pivotExists?: (
		pivotWheres: ReadonlyArray<{
			column: string;
			operator: string;
			value: unknown;
		}>,
	) => { sql: string; bindings: unknown[] };
	/** SQL dialect for compilation — inherited from the owning BaseRepository. */
	#dialect: AtlasDialect;

	constructor(
		tableName: string,
		db: DatabaseConnection,
		hydrateFn: (row: Record<string, unknown>) => T,
		entityClass: new () => T,
		resolveColumn: ColumnResolver = (c) => c,
		softDeletes = false,
		dialect: AtlasDialect = getAtlasDialect(),
		prepareValue: ValuePreparer = (_c, v) => v,
		onDomainEvents?: (events: DomainEvent[]) => Promise<void>,
		scope?: QueryScope,
		bindTransaction?: (trx: DatabaseConnection) => ModelQuery<T>,
	) {
		this.#scope = scope;
		this.#bindTransaction = bindTransaction;
		this.#tableName = tableName;
		this.#db = db;
		this.#hydrateFn = hydrateFn;
		this.#entityClass = entityClass;
		this.#resolveColumn = resolveColumn;
		this.#softDeletes = softDeletes;
		this.#dialect = dialect;
		this.#prepareValue = prepareValue;
		this.#onDomainEvents = onDomainEvents;
	}

	/** @see ValuePreparer — identity unless the owning repository wires prepare in. */
	#prepareValue: ValuePreparer;
	/**
	 * The owning repository's query, rebuilt on a transaction — what
	 * {@link useTransaction} takes the connection, the hydration and the
	 * domain-event sink from. Absent on a query no repository built.
	 */
	#bindTransaction: ((trx: DatabaseConnection) => ModelQuery<T>) | undefined;

	/**
	 * Run this query on `trx` (Lucid `useTransaction`): a query built before the
	 * transaction existed joins it. Built by a repository, it takes that
	 * repository's transactional copy, so the rows it hydrates are bound to the
	 * transaction too (their `save()` / `delete()` stay inside it) and domain
	 * events wait for the commit, exactly as with `Model.query({ client: trx })`.
	 *
	 * Refuses a transaction of another dialect (E_ATLAS_DIALECT_MISMATCH): the
	 * clauses already added were built for this one.
	 */
	useTransaction(trx: DatabaseConnection): this {
		assertTransactionDialect("useTransaction", this.#dialect, trx);
		const bound = this.#bindTransaction?.(trx);
		if (bound === undefined) {
			this.#db = trx;
			return this;
		}
		this.#db = bound.#db;
		this.#hydrateFn = bound.#hydrateFn;
		this.#onDomainEvents = bound.#onDomainEvents;
		this.#bindTransaction = bound.#bindTransaction;
		return this;
	}
	/** @see QueryScope — the owning repository's, carried to every relation query. */
	readonly #scope: QueryScope | undefined;
	/** Lazy m2m `related().query()` on a scoped repository — see `setScopedPivot`. */
	#scopedPivot?: ScopedPivot;
	/** Domain-event bus threaded from the owning repository — propagated to preload repos. */
	#onDomainEvents?: (events: DomainEvent[]) => Promise<void>;

	/** Include soft-deleted rows in the result (default behavior excludes them). */
	withTrashed(): this {
		this.#softScope = "with-trashed";
		return this;
	}

	/** Return ONLY soft-deleted rows (deleted_at IS NOT NULL). */
	onlyTrashed(): this {
		this.#softScope = "only-trashed";
		return this;
	}

	/**
	 * Apply the first `[guard, callback]` whose guard is truthy (Adonis Lucid
	 * `match`); a trailing bare callback is the default, run when none matched.
	 */
	match(
		...blocks: Array<[unknown, (query: this) => void] | ((query: this) => void)>
	): this {
		for (const block of blocks) {
			if (typeof block === "function") {
				block(this);
				return this;
			}
			const [guard, callback] = block;
			if (guard) {
				callback(this);
				return this;
			}
		}
		return this;
	}

	/**
	 * Eager-load a relation (AdonisJS-style).
	 * Relations are never loaded automatically — you must call .preload() explicitly.
	 *
	 * Usage:
	 *   repo.query().preload('posts').exec()
	 *   repo.query().preload('posts', q => q.where('published', true)).exec()
	 */
	preload(relationName: string, callback?: PreloadCallback): this {
		this.#preloads.set(relationName, callback);
		return this;
	}

	/**
	 * Eager-load a relation only if it hasn't been registered yet (Adonis Lucid
	 * `preloadOnce`) — a later `preload`/`preloadOnce` for the same relation is
	 * ignored, so a shared scope can safely add a preload without clobbering one
	 * the caller already set.
	 */
	preloadOnce(relationName: string, callback?: PreloadCallback): this {
		if (!this.#preloads.has(relationName)) {
			this.#preloads.set(relationName, callback);
		}
		return this;
	}

	/**
	 * Register a callback run for every hydrated instance after loading (preloads
	 * included) but before the query resolves (Adonis Lucid `rowTransformer`). The
	 * callback mutates the instance in place — decorate rows with per-query
	 * computed values without a model hook/accessor. Multiple transformers run in
	 * registration order.
	 */
	rowTransformer(callback: (row: T) => void): this {
		this.#rowTransformers.push({ run: callback });
		return this;
	}

	/**
	 * Select columns (default: `*`). The model query builder extends the database
	 * query builder's `select` surface (Lucid parity): bare names, multiple args,
	 * a comma-separated string, an array, an `{ alias: 'column' }` object map, a
	 * `db.raw(...)` fragment, and a named subquery — `select(subquery.as('x'))`.
	 * Plain columns are resolved to their DB column (honouring `@Column`).
	 */
	select(
		...columns: Array<
			| string
			| string[]
			| Record<string, string>
			| RawSql
			| ModelQuery<BaseEntity>
		>
	): this {
		const plain: string[] = [];
		for (const col of columns) {
			if (typeof col === "string") {
				plain.push(...col.split(",").map((c) => c.trim()));
			} else if (Array.isArray(col)) {
				plain.push(...col);
			} else if (col instanceof RawSql) {
				// Lucid `select(db.raw(sql, bindings))` — verbatim fragment + params.
				this.#assertFragmentAllowed("select(db.raw)", col);
				const resolved = rawForDialect(col, this.#dialect);
				this.#selectRaw.push({ sql: resolved.sql, params: resolved.params });
			} else if (col instanceof ModelQuery) {
				// Lucid `select(subquery.as('alias'))` — a correlated subquery column.
				const alias = col.#subqueryAlias;
				if (!alias) {
					throw new E_ATLAS_SUBQUERY_ALIAS();
				}
				const { sql, params } = col.#compiledNative();
				this.#selectRaw.push({
					sql: `(${sql}) AS ${this.#quoteAliasName(alias)}`,
					params,
				});
			} else {
				for (const [alias, expr] of Object.entries(col)) {
					plain.push(`${expr} AS ${alias}`);
				}
			}
		}
		if (plain.length > 0) {
			this.#select = plain.map((c) => this.#resolveSelect(c));
		}
		return this;
	}

	/** Validate + dialect-quote a bare alias identifier. */
	#quoteAliasName(alias: string): string {
		if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(alias)) {
			throw new E_ATLAS_INVALID_ALIAS([alias]);
		}
		const q = this.#dialect === "mysql" ? "`" : '"';
		return `${q}${alias}${q}`;
	}

	/**
	 * Resolve a bare model-property select/returning target to its DB column
	 * (honouring `@Column({ columnName })`), leaving expressions / aliases /
	 * qualified names / `*` untouched. A bare identifier IS validated through the
	 * column resolver — so a typo like `select('lable')` raises the same Atlas
	 * error as `where`/`orderBy`, rather than reaching the DB.
	 */
	#resolveSelect(col: string): string {
		if (/^[A-Za-z_][A-Za-z0-9_]*$/.test(col)) return this.#resolveColumn(col);
		// `col as alias` — resolve the (bare) column part to its DB name, keep the
		// alias verbatim, so `select('label as name')` honours a columnName override.
		const aliased = col.match(
			/^([A-Za-z_][A-Za-z0-9_]*)\s+as\s+([A-Za-z_][A-Za-z0-9_]*)$/i,
		);
		const [, aliasSource, aliasName] = aliased ?? [];
		if (aliasSource !== undefined && aliasName !== undefined) {
			return `${this.#resolveColumn(aliasSource)} AS ${aliasName}`;
		}
		return col;
	}

	where(callback: WhereCallback): this;
	where(column: string, value: unknown): this;
	where(column: string, operator: string, value: unknown): this;
	where(columnOrCb: string | WhereCallback, ...rest: unknown[]): this {
		if (typeof columnOrCb === "function") {
			this.#wheres.push(this.#buildGroup("and", columnOrCb));
			return this;
		}
		return this.#pushWhere("and", columnOrCb, rest);
	}

	orWhere(callback: WhereCallback): this;
	orWhere(column: string, value: unknown): this;
	orWhere(column: string, operator: string, value: unknown): this;
	orWhere(columnOrCb: string | WhereCallback, ...rest: unknown[]): this {
		if (typeof columnOrCb === "function") {
			this.#wheres.push(this.#buildGroup("or", columnOrCb));
			return this;
		}
		return this.#pushWhere("or", columnOrCb, rest);
	}

	whereNull(column: string): this {
		this.#wheres.push({
			type: "and",
			column: this.#resolveColumn(column),
			operator: "IS NULL",
			value: null,
		});
		return this;
	}

	whereNotNull(column: string): this {
		this.#wheres.push({
			type: "and",
			column: this.#resolveColumn(column),
			operator: "IS NOT NULL",
			value: null,
		});
		return this;
	}

	// ─── AND aliases ──────────────────────────────────────────
	//
	// Lucid documents an `and*` spelling alongside every `where*`. They are
	// exact synonyms — the base methods already default to AND — and exist so a
	// chain can say so out loud: `.where(a).andWhere(b)`. Kept as thin
	// delegations rather than duplicated bodies, so they cannot drift.

	andWhere(callback: WhereCallback): this;
	andWhere(column: string, value: unknown): this;
	andWhere(column: string, operator: string, value: unknown): this;
	andWhere(columnOrCb: string | WhereCallback, ...rest: unknown[]): this {
		if (typeof columnOrCb === "function") return this.where(columnOrCb);
		return this.#pushWhere("and", columnOrCb, rest);
	}

	/** Alias of {@link whereNot} (Lucid parity). */
	andWhereNot(column: string, value: unknown): this {
		return this.whereNot(column, value);
	}

	/** Alias of {@link whereIn} (Lucid parity). */
	andWhereIn(column: string, values: readonly unknown[]): this {
		return this.whereIn(column, values);
	}

	/** Alias of {@link whereNotIn} (Lucid parity). */
	andWhereNotIn(column: string, values: readonly unknown[]): this {
		return this.whereNotIn(column, values);
	}

	/** Alias of {@link whereNull} (Lucid parity). */
	andWhereNull(column: string): this {
		return this.whereNull(column);
	}

	/** Alias of {@link whereNotNull} (Lucid parity). */
	andWhereNotNull(column: string): this {
		return this.whereNotNull(column);
	}

	/** Alias of {@link whereBetween} (Lucid parity). */
	andWhereBetween(column: string, range: readonly [unknown, unknown]): this {
		return this.whereBetween(column, range);
	}

	/** Alias of {@link whereNotBetween} (Lucid parity). */
	andWhereNotBetween(column: string, range: readonly [unknown, unknown]): this {
		return this.whereNotBetween(column, range);
	}

	/** Alias of {@link whereLike} (Lucid parity). */
	andWhereLike(column: string, pattern: string): this {
		return this.whereLike(column, pattern);
	}

	/** Alias of {@link whereILike} (Lucid parity). */
	andWhereILike(column: string, pattern: string): this {
		return this.whereILike(column, pattern);
	}

	/** Alias of {@link whereColumn} (Lucid parity). */
	andWhereColumn(left: string, operator: string, right: string): this {
		return this.whereColumn(left, operator, right);
	}

	/**
	 * Negated WHERE (Lucid/Knex `whereNot`) — the same forms as {@link where}: a
	 * `(column, [operator,] value)` comparison, an object (`whereNot({ a: 1 })` →
	 * `a != 1`), or a callback group (`whereNot((q) => …)` → `NOT (…)`).
	 */
	whereNot(callback: WhereCallback): this;
	whereNot(conditions: Record<string, unknown>): this;
	whereNot(column: string, value: unknown): this;
	whereNot(column: string, operator: string, value: unknown): this;
	whereNot(
		columnOrCbOrObj: string | WhereCallback | Record<string, unknown>,
		...rest: unknown[]
	): this {
		if (typeof columnOrCbOrObj === "function") {
			this.#wheres.push({
				...this.#buildGroup("and", columnOrCbOrObj),
				negated: true,
			});
			return this;
		}
		if (typeof columnOrCbOrObj === "object") {
			for (const [col, val] of Object.entries(columnOrCbOrObj)) {
				this.#wheres.push({
					type: "and",
					column: this.#resolveColumn(col),
					operator: "!=",
					value: this.#prep(col, val),
				});
			}
			return this;
		}
		const tail = comparisonTail(rest);
		if (!tail.explicit) {
			this.#wheres.push({
				type: "and",
				column: this.#resolveColumn(columnOrCbOrObj),
				operator: "!=",
				value: this.#prep(columnOrCbOrObj, tail.value),
			});
			return this;
		}
		// (column, operator, value): NOT (col <op> value) via a negated group so any
		// operator negates correctly without an operator-inversion table.
		const col = columnOrCbOrObj;
		this.#wheres.push({
			...this.#buildGroup("and", (q) =>
				q.where(col, tail.operator, tail.value),
			),
			negated: true,
		});
		return this;
	}

	/** `WHERE col IN (...)` — accepts an array of values OR a `ModelQuery` subquery source. */
	whereIn(columns: string[], rows: unknown[][]): this;
	whereIn(
		column: string,
		source: readonly unknown[] | ModelQuery<BaseEntity>,
	): this;
	whereIn(
		columnOrColumns: string | string[],
		source: readonly unknown[] | unknown[][] | ModelQuery<BaseEntity>,
	): this {
		// Tuple form (Lucid `whereIn(['id','email'], [[1,'a@b.com']])`).
		if (Array.isArray(columnOrColumns)) {
			const cols = columnOrColumns.map((c) => this.#resolveColumn(c));
			const rows = (Array.isArray(source) ? source : []).map((r) =>
				(Array.isArray(r) ? r : [r]).map((v, j) =>
					this.#prep(cols[j] ?? "", v),
				),
			);
			this.#wheres.push({
				type: "and",
				kind: "inTuple",
				columns: cols,
				rows,
				negated: false,
			});
			return this;
		}
		if (source instanceof ModelQuery) {
			this.#wheres.push({
				type: "and",
				kind: "inSub",
				negated: false,
				column: this.#resolveColumn(columnOrColumns),
				subquery: source.#buildSpec(),
			});
			return this;
		}
		this.#wheres.push({
			type: "and",
			column: this.#resolveColumn(columnOrColumns),
			operator: "IN",
			value: this.#prep(columnOrColumns, copyList(source)),
		});
		return this;
	}

	/** `WHERE col NOT IN (...)` — accepts an array of values OR a `ModelQuery` subquery source. */
	whereNotIn(
		column: string,
		source: readonly unknown[] | ModelQuery<BaseEntity>,
	): this {
		if (source instanceof ModelQuery) {
			this.#wheres.push({
				type: "and",
				kind: "inSub",
				negated: true,
				column: this.#resolveColumn(column),
				subquery: source.#buildSpec(),
			});
			return this;
		}
		this.#wheres.push({
			type: "and",
			column: this.#resolveColumn(column),
			operator: "NOT IN",
			value: this.#prep(column, copyList(source)),
		});
		return this;
	}

	/** `WHERE col BETWEEN ? AND ?` — inclusive range. */
	whereBetween(column: string, range: readonly [unknown, unknown]): this {
		this.#wheres.push({
			type: "and",
			column: this.#resolveColumn(column),
			operator: "BETWEEN",
			value: this.#prep(column, betweenBounds(column, range)),
		});
		return this;
	}

	/** `WHERE col NOT BETWEEN ? AND ?` */
	whereNotBetween(column: string, range: readonly [unknown, unknown]): this {
		this.#wheres.push({
			type: "and",
			column: this.#resolveColumn(column),
			operator: "NOT BETWEEN",
			value: this.#prep(column, betweenBounds(column, range)),
		});
		return this;
	}

	/** `WHERE col LIKE ?` — case-sensitive pattern match. */
	whereLike(column: string, pattern: string): this {
		this.#wheres.push({
			type: "and",
			column: this.#resolveColumn(column),
			operator: "LIKE",
			value: pattern,
		});
		return this;
	}

	/**
	 * `WHERE col ILIKE ?` — case-insensitive pattern match. Uses native ILIKE
	 * on PostgreSQL; the Rust compiler rewrites it to `LOWER(col) LIKE LOWER(?)`
	 * on SQLite and MySQL at compile time.
	 */
	whereILike(column: string, pattern: string): this {
		this.#wheres.push({
			type: "and",
			column: this.#resolveColumn(column),
			operator: "ILIKE",
			value: pattern,
		});
		return this;
	}

	// ─── OR-combined variants (AdonisJS orWhere* family) ─────────
	// Same predicates as the whereX methods above, combined with OR instead of
	// AND — the named ergonomics Lucid exposes (vs emulating with `orWhere(cb)`).

	/** `OR col IS NULL`. */
	orWhereNull(column: string): this {
		this.#wheres.push({
			type: "or",
			column: this.#resolveColumn(column),
			operator: "IS NULL",
			value: null,
		});
		return this;
	}

	/** `OR col IS NOT NULL`. */
	orWhereNotNull(column: string): this {
		this.#wheres.push({
			type: "or",
			column: this.#resolveColumn(column),
			operator: "IS NOT NULL",
			value: null,
		});
		return this;
	}

	/** `OR col != ?`. */
	orWhereNot(column: string, value: unknown): this {
		this.#wheres.push({
			type: "or",
			column: this.#resolveColumn(column),
			operator: "!=",
			value: this.#prep(column, value),
		});
		return this;
	}

	/** `OR col IN (...)` — array or `ModelQuery` subquery source. */
	orWhereIn(
		column: string,
		source: readonly unknown[] | ModelQuery<BaseEntity>,
	): this {
		if (source instanceof ModelQuery) {
			this.#wheres.push({
				type: "or",
				kind: "inSub",
				negated: false,
				column: this.#resolveColumn(column),
				subquery: source.#buildSpec(),
			});
			return this;
		}
		this.#wheres.push({
			type: "or",
			column: this.#resolveColumn(column),
			operator: "IN",
			value: this.#prep(column, copyList(source)),
		});
		return this;
	}

	/** `OR col NOT IN (...)` — array or `ModelQuery` subquery source. */
	orWhereNotIn(
		column: string,
		source: readonly unknown[] | ModelQuery<BaseEntity>,
	): this {
		if (source instanceof ModelQuery) {
			this.#wheres.push({
				type: "or",
				kind: "inSub",
				negated: true,
				column: this.#resolveColumn(column),
				subquery: source.#buildSpec(),
			});
			return this;
		}
		this.#wheres.push({
			type: "or",
			column: this.#resolveColumn(column),
			operator: "NOT IN",
			value: this.#prep(column, copyList(source)),
		});
		return this;
	}

	/** `OR col BETWEEN ? AND ?`. */
	orWhereBetween(column: string, range: readonly [unknown, unknown]): this {
		this.#wheres.push({
			type: "or",
			column: this.#resolveColumn(column),
			operator: "BETWEEN",
			value: this.#prep(column, betweenBounds(column, range)),
		});
		return this;
	}

	/** `OR col NOT BETWEEN ? AND ?`. */
	orWhereNotBetween(column: string, range: readonly [unknown, unknown]): this {
		this.#wheres.push({
			type: "or",
			column: this.#resolveColumn(column),
			operator: "NOT BETWEEN",
			value: this.#prep(column, betweenBounds(column, range)),
		});
		return this;
	}

	/** `OR col LIKE ?`. */
	orWhereLike(column: string, pattern: string): this {
		this.#wheres.push({
			type: "or",
			column: this.#resolveColumn(column),
			operator: "LIKE",
			value: pattern,
		});
		return this;
	}

	/** `OR col ILIKE ?` (rewritten to LOWER() LIKE LOWER() on sqlite/mysql). */
	orWhereILike(column: string, pattern: string): this {
		this.#wheres.push({
			type: "or",
			column: this.#resolveColumn(column),
			operator: "ILIKE",
			value: pattern,
		});
		return this;
	}

	/**
	 * **⚠ UNSAFE** — append a raw SQL fragment to the WHERE clause with
	 * `?`-style bindings. The Rust compiler re-indexes the placeholders so they
	 * don't clash with other clause params, but everything else in `sql` is
	 * trusted verbatim. Caller is responsible for the fragment's safety — all
	 * **values** must still go through `bindings`.
	 *
	 * Prefer `whereExpr()` for the common case of a column-referencing predicate
	 * where Atlas can handle the identifier quoting for you. Reach for
	 * `whereRaw` only when the SQL is a dialect-specific construct with no
	 * typed equivalent (window functions, `DATE_TRUNC`, vendor extensions…).
	 *
	 *     query.whereRaw('total > ? AND created_at < ?', [100, '2026-01-01'])
	 *
	 * **Strict mode**: when `setAtlasStrictMode(true)` is active (or the
	 * `ATLAS_STRICT` env var is set), this method throws unless called via the
	 * framework-internal `__unsafeWhereRaw` path. Production apps should enable
	 * strict mode and rewrite call sites to use `whereExpr()` / structured
	 * builders.
	 *
	 * @unsafe Raw SQL fragment — never concatenate user input into `sql`.
	 */
	whereRaw(sql: string, bindings: readonly unknown[] = []): this {
		if (isAtlasStrictMode() && !isInternalBypass()) {
			throw new E_STRICT_MODE(
				"whereRaw() is disabled in Atlas strict mode. " +
					"Use whereExpr() or a structured builder method instead. " +
					"Call setAtlasStrictMode(false) at bootstrap if you truly need raw SQL.",
			);
		}
		return this.#pushWhereRaw(sql, bindings);
	}

	/**
	 * Framework-internal raw WHERE path — bypasses strict mode. Used by
	 * relation preload resolvers (join predicates, pivot correlations) and by
	 * the internal `whereExpr(col, extra, op, value)` helper, which has
	 * already validated the fragment against a safe charset.
	 *
	 * Not exported from the package barrel — only accessible inside the Atlas
	 * codebase via direct ModelQuery instance access.
	 */
	#pushWhereRaw(
		sql: string,
		bindings: readonly unknown[] = [],
		type: "and" | "or" = "and",
	): this {
		this.#wheres.push({
			type,
			kind: "raw",
			sql,
			bindings: [...bindings],
		});
		return this;
	}

	/** A raw constraint of the framework's own (already-quoted SQL), kept out of the caller's group. */
	#constrainRaw(sql: string, bindings: readonly unknown[] = []): this {
		this.#constraints.push({
			type: "and",
			kind: "raw",
			sql,
			bindings: [...bindings],
		});
		return this;
	}

	/** Alias of {@link whereRaw} (Lucid parity). Subject to the same strict-mode gate. */
	andWhereRaw(sql: string, bindings: readonly unknown[] = []): this {
		return this.whereRaw(sql, bindings);
	}

	/**
	 * `OR <raw fragment>` (Lucid parity).
	 *
	 * @unsafe Raw SQL fragment — never concatenate user input into `sql`.
	 * Subject to the same strict-mode gate as {@link whereRaw}.
	 */
	orWhereRaw(sql: string, bindings: readonly unknown[] = []): this {
		this.#assertRawAllowed("orWhereRaw");
		return this.#pushWhereRaw(sql, bindings, "or");
	}

	/** Shared strict-mode gate for the raw WHERE entry points. */
	/**
	 * Strict mode for a `db.raw()` fragment handed to a non-`*Raw` method:
	 * it is raw SQL all the same. A `db.ref()` is a validated identifier, not
	 * SQL, and passes.
	 */
	#assertFragmentAllowed(method: string, fragment: RawSql): void {
		if (!(fragment instanceof RefSql)) this.#assertRawAllowed(method);
	}

	#assertRawAllowed(method: string): void {
		assertRawSqlAllowed(method);
	}

	/**
	 * Framework-internal: add a constraint the caller's clauses cannot escape —
	 * the key of a `related().query()`. `apply` writes it with the usual where
	 * methods; what it adds is ANDed, at compile time, with everything the
	 * caller chains, taken as one group, on reads and on `update()` /
	 * `delete()` / `increment()` alike. Not exported from the barrel.
	 */
	constrain(apply: (q: ModelQuery<BaseEntity>) => void): this {
		const scratch = this.#scratch();
		apply(scratch);
		this.#constraints.push(...scratch.#wheres);
		return this;
	}

	/** An empty query on this table, to collect clauses written with the where methods. */
	#scratch(): ModelQuery<BaseEntity> {
		return new ModelQuery<BaseEntity>(
			this.#tableName,
			this.#db,
			neverHydrated,
			this.#entityClass,
			this.#resolveColumn,
			false,
			this.#dialect,
			this.#prepareValue,
		);
	}

	/**
	 * Every WHERE clause of a statement on this query: the caller's, ANDed with
	 * the guards — the framework's constraints, the scope, the m2m pivot lookup
	 * and the soft-delete filter. Built fresh on each call, so compiling twice
	 * (a count, a sub-query) stacks nothing.
	 */
	#guardedWheres(softScope: SoftDeleteScope = this.#softScope): WhereClause[] {
		const guards: WhereClause[] = [...this.#constraints];
		const scoped = this.#ownScope();
		if (scoped.length > 0)
			guards.push({ type: "and", kind: "group", conditions: scoped });
		// Lazy m2m `related().query()`: the pivot lookup, folding in any
		// `.wherePivot()` recorded since the proxy handed back this query.
		if (this.#scopedPivot) {
			guards.push(this.#scopedPivotClause(this.#scopedPivot));
		} else if (this.#pivotExists) {
			const { sql, bindings } = this.#pivotExists(this.#pivotWheres);
			guards.push({ type: "and", kind: "raw", sql, bindings: [...bindings] });
		}
		// `@SoftDeletes`: resolved through the column resolver so a
		// `@Column({ columnName })` on the soft-delete column is honoured here as
		// on the write side. `withTrashed()` adds no filter.
		if (this.#softDeletes && softScope !== "with-trashed") {
			guards.push({
				type: "and",
				column: this.#deletedAtColumn(),
				operator: softScope === "default" ? "IS NULL" : "IS NOT NULL",
				value: null,
			});
		}
		return guarded(this.#callerWheres(), guards, scoped.length > 0);
	}

	/**
	 * Framework-internal: register the deferred m2m EXISTS predicate for a lazy
	 * `related().query()`. The builder is re-invoked on every `#buildSpec()` with
	 * the pivot constraints known at that moment, so `.wherePivot()` added after
	 * the proxy returned still applies. Not exported from the barrel.
	 */
	setPivotExistsBuilder(
		builder: (
			pivotWheres: ReadonlyArray<{
				column: string;
				operator: string;
				value: unknown;
			}>,
		) => { sql: string; bindings: unknown[] },
	): this {
		this.#pivotExists = builder;
		return this;
	}

	/**
	 * Framework-internal: the pivot lookup of a lazy m2m `related().query()` on
	 * a scoped repository, in place of {@link setPivotExistsBuilder}. Compiled
	 * as `related.pk IN (SELECT other FROM pivot WHERE fk = ? AND <wherePivot>
	 * AND (<scope>))`, so the scope reaches the pivot rows too. Not exported from
	 * the barrel.
	 */
	setScopedPivot(pivot: ScopedPivot): this {
		this.#scopedPivot = pivot;
		return this;
	}

	/**
	 * Framework-internal: the scope's constraints for this query's table, as one
	 * group to AND into a statement the repository compiles itself
	 * (`updateById`, `increment`, …). `undefined` when nothing is scoped.
	 */
	scopeConstraint(): object | undefined {
		const scoped = this.#ownScope();
		return scoped.length > 0
			? { type: "and", kind: "group", conditions: scoped }
			: undefined;
	}

	/**
	 * Framework-internal: {@link scopeConstraint} with every column the scope
	 * names through the where methods qualified by this query's table — the
	 * form the update branch of an upsert needs, where a bare column is
	 * ambiguous between the existing row and the proposed one. A raw fragment
	 * in the scope stays as written.
	 */
	qualifiedScopeConstraint(): object | undefined {
		const table = this.#tableName;
		const resolve = this.#resolveColumn;
		const scoped = this.#scopeOn(
			table,
			this.#entityClass,
			(column) => {
				const resolved = resolve(column);
				return resolved.includes(".") ? resolved : `${table}.${resolved}`;
			},
			this.#prepareValue,
		);
		return scoped.length > 0
			? { type: "and", kind: "group", conditions: scoped }
			: undefined;
	}

	/** The scope's constraints for this query's own table. */
	#ownScope(): WhereClause[] {
		return this.#scopeOn(
			this.#tableName,
			this.#entityClass,
			this.#resolveColumn,
			this.#prepareValue,
		);
	}

	/**
	 * Run the scope against `table` and return the constraints it added. A pivot
	 * table has no model: it is passed `BaseEntity`, columns as written.
	 */
	#scopeOn(
		table: string,
		entityClass: new () => BaseEntity,
		resolveColumn: ColumnResolver,
		prepareValue: ValuePreparer,
	): WhereClause[] {
		const scope = this.#scope;
		if (!scope) return [];
		const scratch = new ModelQuery<BaseEntity>(
			table,
			this.#db,
			neverHydrated,
			entityClass,
			resolveColumn,
			false,
			this.#dialect,
			prepareValue,
		);
		scope(scratch, table);
		return scratch.#wheres;
	}

	/**
	 * A query on an intermediate table — pivot or through — that carries this
	 * query's scope, projects the one `column` the caller matches against, and
	 * is correlated by `correlation` (a raw, already-quoted predicate).
	 */
	#scopedIntermediate(
		table: string,
		owner: (new () => BaseEntity) | undefined,
		column: string,
		correlation: { sql: string; bindings: unknown[] },
	): ModelQuery<BaseEntity> {
		const q = new ModelQuery<BaseEntity>(
			table,
			this.#db,
			neverHydrated,
			owner ?? BaseEntity,
			owner ? buildColumnResolver(owner) : (c) => c,
			false,
			this.#dialect,
			owner ? buildValuePreparer(owner) : (_c, v) => v,
			undefined,
			this.#scope,
		);
		// A raw projection, not `select()`: a plain column list gets the model's
		// primary key appended, and an `IN (SELECT …)` must project one column.
		q.#selectRaw.push({ sql: this.#quoteCol(column), params: [] });
		q.#pushWhereRaw(correlation.sql, correlation.bindings);
		return q;
	}

	#scopedPivotClause(pivot: ScopedPivot): WhereClause {
		const q = this.#scopedIntermediate(pivot.table, undefined, pivot.otherKey, {
			sql: `${this.#quoteCol(`${pivot.table}.${pivot.foreignKey}`)} = ${pivot.parentPlaceholder}`,
			bindings: [pivot.parentId()],
		});
		for (const w of this.#pivotWheres) {
			const values = Array.isArray(w.value) ? w.value : [w.value];
			if (
				(w.operator === "IN" || w.operator === "NOT IN") &&
				values.length === 0
			) {
				// IN () matches nothing; NOT IN () matches everything.
				if (w.operator === "IN") q.#pushWhereRaw("1 = 0");
				continue;
			}
			q.#wheres.push({
				type: "and",
				column: `${pivot.table}.${w.column}`,
				operator: w.operator,
				value: w.value,
			});
		}
		return {
			type: "and",
			kind: "inSub",
			negated: false,
			column: pivot.relatedColumn,
			subquery: q.#buildSpec(),
		};
	}

	/**
	 * **SAFE** alternative to `whereRaw` for the common case of a single
	 * SQL expression built from a validated column + operator + bound value.
	 * The column goes through the normal identifier quoter (rejects injection
	 * characters), the operator is validated against the Rust allowlist, and
	 * the value is always bound — never interpolated. Use this in app code;
	 * reserve `whereRaw` for dialect-specific constructs with no typed form.
	 *
	 *     query.whereExpr('total', '>', 100)                   // WHERE "total" > ?
	 *     query.whereExpr('total', '+ tax', '>=', 100)         // WHERE "total" + tax >= ?
	 *
	 * The optional `extraExpression` parameter is appended to the quoted column
	 * identifier before the operator. It is a tail of arithmetic: one or more
	 * `operator operand` pairs, with `+ - * /` as operators and, as operands,
	 * numbers, columns, parenthesised arithmetic and calls to `abs ceil floor
	 * round coalesce nullif length lower upper trim replace substring now`.
	 * No quote, no comment (`--`, slash-star), no qualified name, no SQL
	 * keyword. The compiler tokenises the whole fragment and refuses whatever
	 * it cannot place, so the call throws at construction time.
	 */
	whereExpr(column: string, operator: string, value: unknown): this;
	whereExpr(
		column: string,
		extraExpression: string,
		operator: string,
		value: unknown,
	): this;
	whereExpr(column: string, operatorOrExtra: string, ...rest: unknown[]): this {
		// 3-arg form: whereExpr(col, op, value)
		// 4-arg form: whereExpr(col, extraExpr, op, value) — told apart by arity,
		// so an `undefined` value cannot shift the extra into the operator slot.
		const hasExtra = rest.length >= 2;
		// One string is checked and interpolated: a value that is not a string
		// is read as its text here, never a second time further down.
		const extra = hasExtra ? String(operatorOrExtra) : "";
		const op = hasExtra ? String(rest[0]) : operatorOrExtra;
		const value = hasExtra ? rest[1] : rest[0];
		if (hasExtra) {
			// Read by the compiler's own tokenizer, so the check and the server
			// agree on what a call is: a charset plus a `name(` pattern took
			// `pg_sleep/**/(2)` for a bare word, and the server called it.
			checkArithmeticTailNative(extra);
			// `op` is interpolated raw into the fragment below, so it MUST be
			// allow-listed — the 3-arg path gets this from the Rust operator
			// validation, but the raw 4-arg path bypasses Rust and would
			// otherwise let `op` inject (e.g. `'> 0 OR 1=1 --'`).
			if (!WHEREEXPR_OPERATORS.has(op)) {
				throw new E_ATLAS_INVALID_OPERATOR([
					`whereExpr: operator '${op}' is not allowed. Use one of ${[...WHEREEXPR_OPERATORS].join(" ")}, or whereRaw() for anything else.`,
				]);
			}
		}
		const resolved = this.#resolveColumn(column);
		// Route through the standard WHERE path so the Rust compiler quotes the
		// column and validates the operator. For the extra-expression form we
		// build a raw WHERE internally via #pushWhereRaw (strict-mode exempt) —
		// but only AFTER the compiler has accepted the extra expression AND
		// the operator has passed the allow-list above.
		if (hasExtra) {
			const q = this.#quote(resolved);
			return this.#pushWhereRaw(`${q} ${extra} ${op} ?`, [
				this.#prep(column, value),
			]);
		}
		this.#wheres.push({
			type: "and",
			column: resolved,
			operator: op,
			value: this.#prep(column, value),
		});
		return this;
	}

	/**
	 * Compare two COLUMNS (AdonisJS/Knex `whereColumn`) — `WHERE "a" op "b"`.
	 * Both sides go through the identifier quoter (injection-safe) and the
	 * operator is allow-listed; nothing is bound (it's a column reference, not a
	 * value), which the standard `where`/`whereExpr` value-binding path can't do.
	 */
	// ─── EXISTS ───────────────────────────────────────────────
	//
	// `whereExists` lived only on the low-level `query/QueryBuilder`, not on the
	// builder `repo.query()` actually hands back, so it was unreachable from
	// normal use. The subquery is another `ModelQuery`; correlate it to the
	// outer table with `whereColumn`:
	//
	//     userRepo.query().whereExists(
	//       postRepo.query().whereColumn('posts.user_id', '=', 'users.id')
	//     )
	//
	// For relation-shaped EXISTS, prefer `whereHas`/`has`, which derive the
	// join predicate from the relation metadata.

	/** `WHERE EXISTS (subquery)` (Lucid parity). */
	whereExists(subquery: ModelQuery<BaseEntity>): this {
		return this.#pushExists("and", false, subquery);
	}

	/** Alias of {@link whereExists} (Lucid parity). */
	andWhereExists(subquery: ModelQuery<BaseEntity>): this {
		return this.#pushExists("and", false, subquery);
	}

	/** `OR EXISTS (subquery)` (Lucid parity). */
	orWhereExists(subquery: ModelQuery<BaseEntity>): this {
		return this.#pushExists("or", false, subquery);
	}

	/** `WHERE NOT EXISTS (subquery)` (Lucid parity). */
	whereNotExists(subquery: ModelQuery<BaseEntity>): this {
		return this.#pushExists("and", true, subquery);
	}

	/** Alias of {@link whereNotExists} (Lucid parity). */
	andWhereNotExists(subquery: ModelQuery<BaseEntity>): this {
		return this.#pushExists("and", true, subquery);
	}

	/** `OR NOT EXISTS (subquery)` (Lucid parity). */
	orWhereNotExists(subquery: ModelQuery<BaseEntity>): this {
		return this.#pushExists("or", true, subquery);
	}

	// ─── JSON ─────────────────────────────────────────────────
	//
	// Every value crosses the boundary as a bound param — the path and the
	// compared value both. Only the column is a quoted identifier. Path access
	// and containment are each spelled per dialect, and SQLite has no
	// containment operator, so `*JsonSupersetOf`/`*JsonSubsetOf` refuse there.

	/**
	 * `WHERE <col at path> <op> ?` — compare a value inside a JSON column
	 * (Lucid/Knex `whereJsonPath`). `path` is a JSONPath (`$.a.b`, `$.items[0]`).
	 *
	 *     query.whereJsonPath('data', '$.address.city', '=', 'Paris')
	 */
	whereJsonPath(column: string, path: string, value: unknown): this;
	whereJsonPath(
		column: string,
		path: string,
		operator: string,
		value: unknown,
	): this;
	whereJsonPath(column: string, path: string, ...rest: unknown[]): this {
		return this.#pushJsonPathArgs("and", column, path, rest);
	}

	/** Alias of {@link whereJsonPath} (Lucid parity). Operator defaults to `=`. */
	andWhereJsonPath(column: string, path: string, value: unknown): this;
	andWhereJsonPath(
		column: string,
		path: string,
		operator: string,
		value: unknown,
	): this;
	andWhereJsonPath(column: string, path: string, ...rest: unknown[]): this {
		return this.#pushJsonPathArgs("and", column, path, rest);
	}

	/** `OR <col at path> <op> ?` (Lucid parity). Operator defaults to `=`. */
	orWhereJsonPath(column: string, path: string, value: unknown): this;
	orWhereJsonPath(
		column: string,
		path: string,
		operator: string,
		value: unknown,
	): this;
	orWhereJsonPath(column: string, path: string, ...rest: unknown[]): this {
		return this.#pushJsonPathArgs("or", column, path, rest);
	}

	/** Resolve the optional-operator JSONPath form, then push (default op `=`). */
	#pushJsonPathArgs(
		type: "and" | "or",
		column: string,
		path: string,
		rest: readonly unknown[],
	): this {
		const { operator, value } = comparisonTail(rest);
		return this.#pushJson(type, false, "path", column, value, path, operator);
	}

	/**
	 * Structural JSON match (Lucid `whereJson`) — the column's JSON must equal
	 * `value` (canonical comparison on Postgres/MySQL). AND is the default.
	 */
	whereJson(column: string, value: unknown): this {
		return this.#pushJson("and", false, "equals", column, value);
	}
	/** Alias of {@link whereJson} (Lucid `andWhereJson`). */
	andWhereJson(column: string, value: unknown): this {
		return this.#pushJson("and", false, "equals", column, value);
	}
	/** OR form of {@link whereJson} (Lucid `orWhereJson`). */
	orWhereJson(column: string, value: unknown): this {
		return this.#pushJson("or", false, "equals", column, value);
	}
	/** WHERE NOT structural JSON match (Lucid `whereNotJson`). */
	whereNotJson(column: string, value: unknown): this {
		return this.#pushJson("and", true, "equals", column, value);
	}
	/** Alias of {@link whereNotJson} (Lucid `andWhereNotJson`). */
	andWhereNotJson(column: string, value: unknown): this {
		return this.#pushJson("and", true, "equals", column, value);
	}
	/** OR NOT structural JSON match (Lucid `orWhereNotJson`). */
	orWhereNotJson(column: string, value: unknown): this {
		return this.#pushJson("or", true, "equals", column, value);
	}

	/**
	 * `WHERE <col> @> ?` — the JSON column contains `value` (Lucid/Knex
	 * `whereJsonSupersetOf`). `value` is any JSON-serialisable value.
	 *
	 * Postgres and MySQL only — SQLite has no JSON containment operator and the
	 * compiler raises `E_UNSUPPORTED` there.
	 */
	whereJsonSupersetOf(column: string, value: unknown): this {
		return this.#pushJson("and", false, "superset", column, value);
	}

	/** Alias of {@link whereJsonSupersetOf} (Lucid parity). */
	andWhereJsonSupersetOf(column: string, value: unknown): this {
		return this.#pushJson("and", false, "superset", column, value);
	}

	/** `OR <col> @> ?` (Lucid parity). See {@link whereJsonSupersetOf}. */
	orWhereJsonSupersetOf(column: string, value: unknown): this {
		return this.#pushJson("or", false, "superset", column, value);
	}

	/** `WHERE NOT (<col> @> ?)` (Lucid parity). */
	whereNotJsonSupersetOf(column: string, value: unknown): this {
		return this.#pushJson("and", true, "superset", column, value);
	}

	/** `OR NOT (<col> @> ?)` (Lucid parity). */
	orWhereNotJsonSupersetOf(column: string, value: unknown): this {
		return this.#pushJson("or", true, "superset", column, value);
	}

	/**
	 * `WHERE <col> <@ ?` — the JSON column is contained in `value` (Lucid/Knex
	 * `whereJsonSubsetOf`). Postgres/MySQL only; see {@link whereJsonSupersetOf}.
	 */
	whereJsonSubsetOf(column: string, value: unknown): this {
		return this.#pushJson("and", false, "subset", column, value);
	}

	/** Alias of {@link whereJsonSubsetOf} (Lucid parity). */
	andWhereJsonSubsetOf(column: string, value: unknown): this {
		return this.#pushJson("and", false, "subset", column, value);
	}

	/** `OR <col> <@ ?` (Lucid parity). See {@link whereJsonSubsetOf}. */
	orWhereJsonSubsetOf(column: string, value: unknown): this {
		return this.#pushJson("or", false, "subset", column, value);
	}

	/** `WHERE NOT (<col> <@ ?)` (Lucid parity). */
	whereNotJsonSubsetOf(column: string, value: unknown): this {
		return this.#pushJson("and", true, "subset", column, value);
	}

	/** `OR NOT (<col> <@ ?)` (Lucid parity). */
	orWhereNotJsonSubsetOf(column: string, value: unknown): this {
		return this.#pushJson("or", true, "subset", column, value);
	}

	// Lucid's canonical containment names drop the `Of` suffix — kept as aliases.
	/** Lucid `whereJsonSuperset` (alias of {@link whereJsonSupersetOf}). */
	whereJsonSuperset(column: string, value: unknown): this {
		return this.#pushJson("and", false, "superset", column, value);
	}
	/** Lucid `andWhereJsonSuperset`. */
	andWhereJsonSuperset(column: string, value: unknown): this {
		return this.#pushJson("and", false, "superset", column, value);
	}
	/** Lucid `orWhereJsonSuperset`. */
	orWhereJsonSuperset(column: string, value: unknown): this {
		return this.#pushJson("or", false, "superset", column, value);
	}
	/** Lucid `whereNotJsonSuperset`. */
	whereNotJsonSuperset(column: string, value: unknown): this {
		return this.#pushJson("and", true, "superset", column, value);
	}
	/** Lucid `orWhereNotJsonSuperset`. */
	orWhereNotJsonSuperset(column: string, value: unknown): this {
		return this.#pushJson("or", true, "superset", column, value);
	}
	/** Lucid `whereJsonSubset` (alias of {@link whereJsonSubsetOf}). */
	whereJsonSubset(column: string, value: unknown): this {
		return this.#pushJson("and", false, "subset", column, value);
	}
	/** Lucid `andWhereJsonSubset`. */
	andWhereJsonSubset(column: string, value: unknown): this {
		return this.#pushJson("and", false, "subset", column, value);
	}
	/** Lucid `orWhereJsonSubset`. */
	orWhereJsonSubset(column: string, value: unknown): this {
		return this.#pushJson("or", false, "subset", column, value);
	}
	/** Lucid `whereNotJsonSubset`. */
	whereNotJsonSubset(column: string, value: unknown): this {
		return this.#pushJson("and", true, "subset", column, value);
	}
	/** Lucid `orWhereNotJsonSubset`. */
	orWhereNotJsonSubset(column: string, value: unknown): this {
		return this.#pushJson("or", true, "subset", column, value);
	}

	#pushJson(
		type: "and" | "or",
		negated: boolean,
		jsonOp: "path" | "superset" | "subset" | "equals",
		column: string,
		value: unknown,
		path?: string,
		operator?: string,
	): this {
		// A JSONPath is bound, not interpolated, so injection is not the concern
		// here — a clear early error for a malformed path is. Lucid/Knex paths
		// start at the document root.
		if (path !== undefined && !path.startsWith("$")) {
			throw new E_ATLAS_INVALID_JSON_PATH([path]);
		}
		// Containment binds the value as JSON TEXT: `$1::jsonb` parses a string,
		// and MySQL's JSON_CONTAINS takes a JSON document — a raw JS array bound
		// as-is would not cast. A path comparison keeps its scalar value.
		const bound =
			jsonOp === "path"
				? value
				: typeof value === "string"
					? value
					: JSON.stringify(value);
		this.#wheres.push({
			type,
			kind: "json",
			jsonOp,
			column: this.#resolveColumn(column),
			negated,
			path,
			operator,
			value: bound,
		});
		return this;
	}

	#pushExists(
		type: "and" | "or",
		negated: boolean,
		subquery: ModelQuery<BaseEntity>,
	): this {
		// `#buildSpec` is private, but private access is per-class, not per
		// instance: another ModelQuery's spec is reachable from here.
		this.#wheres.push({
			type,
			kind: "exists",
			negated,
			subquery: subquery.#buildSpec(),
		});
		return this;
	}

	whereColumn(left: string, operator: string, right: string): this {
		return this.#whereColumn("and", left, operator, right);
	}

	/** `OR`-combined {@link whereColumn}. */
	orWhereColumn(left: string, operator: string, right: string): this {
		return this.#whereColumn("or", left, operator, right);
	}

	/** `WHERE NOT (left <op> right)` — negation of {@link whereColumn} (Lucid parity). */
	whereNotColumn(left: string, operator: string, right: string): this {
		return this.#whereColumn("and", left, operator, right, true);
	}

	/** Alias of {@link whereNotColumn} (Lucid parity). */
	andWhereNotColumn(left: string, operator: string, right: string): this {
		return this.#whereColumn("and", left, operator, right, true);
	}

	/** `OR NOT (left <op> right)` (Lucid parity). */
	orWhereNotColumn(left: string, operator: string, right: string): this {
		return this.#whereColumn("or", left, operator, right, true);
	}

	#whereColumn(
		type: "and" | "or",
		left: string,
		operator: string,
		right: string,
		negated = false,
	): this {
		if (!WHEREEXPR_OPERATORS.has(operator)) {
			throw new E_ATLAS_INVALID_OPERATOR([
				`whereColumn: operator '${operator}' is not allowed. Use one of ${[...WHEREEXPR_OPERATORS].join(" ")}.`,
			]);
		}
		// Both operands are interpolated as raw identifiers (no value binding for a
		// column reference), and #quote is a plain wrapper that does NOT escape an
		// embedded quote — so validate each RESOLVED identifier against a strict
		// `[table.]column` charset. This closes the injection surface regardless of
		// what #resolveColumn returns (it can be an identity resolver on sub-queries).
		const safe = (name: string): string => {
			const resolved = this.#resolveColumnReference(name);
			if (
				!/^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$/.test(resolved)
			) {
				throw new E_UNSAFE_IDENTIFIER([
					`whereColumn: '${name}' is not a valid column identifier ([table.]column, alphanumeric + underscore).`,
				]);
			}
			// Quote each dotted segment separately → `"table"."column"`, never a
			// single mis-quoted `"table.column"`.
			return resolved
				.split(".")
				.map((part) => this.#quote(part))
				.join(".");
		};
		const predicate = `${safe(left)} ${operator} ${safe(right)}`;
		// Both operands are already validated identifiers and the operator is
		// allow-listed, so wrapping in NOT(...) adds no new surface.
		const sql = negated ? `NOT (${predicate})` : predicate;
		this.#wheres.push({ type, kind: "raw", sql, bindings: [] });
		return this;
	}

	/**
	 * Resolve a column reference that may legitimately point at a table other
	 * than this query's own.
	 *
	 * `#resolveColumn` only knows the entity's own columns, so it rejects
	 * anything qualified. That is right for a value predicate, but wrong for a
	 * column-to-column one: a correlated subquery
	 * (`whereExists(post.query().whereColumn('posts.user_id', '=', 'users.id'))`)
	 * and a joined query both have to name another table, and atlas cannot know
	 * that table's columns. So: an unqualified name resolves as usual (typos
	 * still get the helpful error), and a `table.column` naming a different
	 * table passes through — validated against the identifier charset here and
	 * quoted segment by segment by the caller, never interpolated loose. A typo
	 * in that case surfaces as a database error rather than an atlas one, which
	 * is the unavoidable cost of referencing a table we have no metadata for.
	 */
	#resolveColumnReference(name: string): string {
		const qualified =
			/^([A-Za-z_][A-Za-z0-9_]*)\.([A-Za-z_][A-Za-z0-9_]*)$/.exec(name);
		if (!qualified) return this.#resolveColumn(name);

		// Both groups always match; the defaults only satisfy the index type.
		const [, table = "", column = ""] = qualified;
		// Our own table: resolve the column half so `@Column({ columnName })` and
		// the camel→snake convention still apply.
		if (table === this.#tableName) {
			return `${table}.${this.#resolveColumn(column)}`;
		}
		// Another table in scope (outer query or JOIN). Charset-checked by the
		// regex above and quoted segment by segment by the caller — strict mode
		// does not apply, since its concern is unvalidated SQL reaching the
		// compiler and this identifier is validated.
		return `${table}.${column}`;
	}

	/**
	 * `WHERE EXISTS (SELECT * FROM related WHERE <join> AND <cb>)` — filter parent rows
	 * by the existence of related rows, optionally constrained by a callback.
	 *
	 *     userRepo.query().whereHas('comments', q => q.where('approved', true))
	 */
	whereHas(
		relationName: string,
		callback?: (query: ModelQuery<BaseEntity>) => void,
	): this {
		this.#wheres.push(
			this.#buildExistsClause("and", false, relationName, callback),
		);
		return this;
	}

	/** `OR WHERE EXISTS (...)` — composes with surrounding WHERE groups. */
	orWhereHas(
		relationName: string,
		callback?: (query: ModelQuery<BaseEntity>) => void,
	): this {
		this.#wheres.push(
			this.#buildExistsClause("or", false, relationName, callback),
		);
		return this;
	}

	/** `WHERE NOT EXISTS (...)` — negation of whereHas. */
	whereDoesntHave(
		relationName: string,
		callback?: (query: ModelQuery<BaseEntity>) => void,
	): this {
		this.#wheres.push(
			this.#buildExistsClause("and", true, relationName, callback),
		);
		return this;
	}

	orWhereDoesntHave(
		relationName: string,
		callback?: (query: ModelQuery<BaseEntity>) => void,
	): this {
		this.#wheres.push(
			this.#buildExistsClause("or", true, relationName, callback),
		);
		return this;
	}

	/** Alias of {@link whereHas} (Lucid parity) — `whereHas` is already AND. */
	andWhereHas(
		relationName: string,
		callback?: (query: ModelQuery<BaseEntity>) => void,
	): this {
		return this.whereHas(relationName, callback);
	}

	/** Alias of {@link whereDoesntHave} (Lucid parity). */
	andWhereDoesntHave(
		relationName: string,
		callback?: (query: ModelQuery<BaseEntity>) => void,
	): this {
		return this.whereDoesntHave(relationName, callback);
	}

	/**
	 * Short form of `whereHas`. With an operator + count, emits a count threshold:
	 *   has('comments')          → EXISTS (SELECT * FROM comments WHERE <join>)
	 *   has('comments', '>', 2)  → EXISTS (... HAVING COUNT(*) > ?)
	 */
	has(relationName: string, countOp?: string, countThreshold?: number): this {
		this.#wheres.push(
			this.#buildExistsClause(
				"and",
				false,
				relationName,
				undefined,
				countOp,
				countThreshold,
			),
		);
		return this;
	}

	orHas(relationName: string, countOp?: string, countThreshold?: number): this {
		this.#wheres.push(
			this.#buildExistsClause(
				"or",
				false,
				relationName,
				undefined,
				countOp,
				countThreshold,
			),
		);
		return this;
	}

	/** `WHERE NOT EXISTS (...)` — short form. */
	doesntHave(relationName: string): this {
		this.#wheres.push(this.#buildExistsClause("and", true, relationName));
		return this;
	}

	/** `OR NOT EXISTS (...)` — the OR form of {@link doesntHave} (Lucid parity). */
	orDoesntHave(relationName: string): this {
		this.#wheres.push(this.#buildExistsClause("or", true, relationName));
		return this;
	}

	/** Alias of {@link has} (Lucid parity) — `has` is already AND. */
	andHas(
		relationName: string,
		countOp?: string,
		countThreshold?: number,
	): this {
		return this.has(relationName, countOp, countThreshold);
	}

	/** Alias of {@link doesntHave} (Lucid parity). */
	andDoesntHave(relationName: string): this {
		return this.doesntHave(relationName);
	}

	/**
	 * Set this query's projection alias — only meaningful when this ModelQuery
	 * is used as the sub-builder callback argument of `withCount` / `withAggregate`.
	 * The outer query reads `#subqueryAlias` to rename the `$extras` key.
	 *
	 *     repo.query().withCount('posts', q => q.as('published').where('published', true))
	 *     // → $extras.published (instead of posts_count)
	 */
	as(alias: string): this {
		this.#subqueryAlias = alias;
		return this;
	}

	/** Read-only accessor used by lazy loaders to recover the alias set via `.as()`. */
	get subqueryAlias(): string | undefined {
		return this.#subqueryAlias;
	}

	/** Read-only accessor used by lazy loaders to list the aliases projected by withCount/withAggregate. */
	get projectedAliases(): readonly string[] {
		return this.#selectSubqueries.map((s) => s.alias);
	}

	// --- Sub-builder aggregate setters (used inside withCount / withAggregate callbacks) ---

	/** Set this sub-builder's SELECT to an aggregate expression. Used inside `withAggregate` callbacks. */
	selectAggregate(
		kind: "count" | "sum" | "avg" | "min" | "max",
		column: string = "*",
	): this {
		const fn = kind.toUpperCase();
		if (column === "*") {
			this.#select = [`${fn}(*)`];
		} else {
			this.#select = [`${fn}(${this.#resolveColumn(column)})`];
		}
		return this;
	}

	// --- Aggregates (Lucid `Aggregate<this>`) ---

	/**
	 * Project `FN(column) AS alias` for every target the call named.
	 *
	 * DISTINCT goes INSIDE the parentheses and the alias outside, which is why
	 * the alias is split off before the function is applied.
	 */
	#projectAggregate(
		fn: string,
		columns: AggregateColumns | AggregateColumnsMap,
		alias: string | undefined,
		distinct: boolean,
	): this {
		const keyword = distinct ? "DISTINCT " : "";
		for (const target of aggregateTargets(columns, alias)) {
			const inner =
				target.column === "*"
					? "*"
					: this.#quoteCol(this.#resolveColumn(target.column));
			const call = `${fn}(${keyword}${inner})`;
			this.#selectRaw.push({
				sql:
					target.alias === undefined
						? call
						: `${call} AS ${this.#quoteAliasName(target.alias)}`,
				params: [],
			});
		}
		return this;
	}

	/**
	 * COUNT — a projection, like every other aggregate.
	 *
	 * Chainable and returning the builder, which is Lucid's single `Aggregate`
	 * shape for all eight. The value lands in `$extras`:
	 *
	 *     const [row] = await User.query().count('* as total')
	 *     Number(row.$extras.total)
	 *
	 * BREAKING — `await q.count()` used to answer a number. Half the set behaved
	 * that way and half did not, so `count('appid')` chained while
	 * `countDistinct('appid')` resolved to a number, and code written from one
	 * shape failed on the other. It also broke the relation aggregates this
	 * class documents: `withAggregate('posts', q => q.sum('views').as('total'))`
	 * called `.as()` on a promise.
	 */
	count(columns: AggregateColumns, alias?: string): this;
	count(columns: AggregateColumnsMap): this;
	count(columns: AggregateColumns | AggregateColumnsMap, alias?: string): this {
		return this.#projectAggregate("COUNT", columns, alias, false);
	}

	/** SUM — see {@link count} for the shape all eight share. */
	sum(columns: AggregateColumns, alias?: string): this;
	sum(columns: AggregateColumnsMap): this;
	sum(columns: AggregateColumns | AggregateColumnsMap, alias?: string): this {
		return this.#projectAggregate("SUM", columns, alias, false);
	}

	/** AVG — see {@link count} for the shape all eight share. */
	avg(columns: AggregateColumns, alias?: string): this;
	avg(columns: AggregateColumnsMap): this;
	avg(columns: AggregateColumns | AggregateColumnsMap, alias?: string): this {
		return this.#projectAggregate("AVG", columns, alias, false);
	}

	/** MIN — see {@link count} for the shape all eight share. */
	min(columns: AggregateColumns, alias?: string): this;
	min(columns: AggregateColumnsMap): this;
	min(columns: AggregateColumns | AggregateColumnsMap, alias?: string): this {
		return this.#projectAggregate("MIN", columns, alias, false);
	}

	/** MAX — see {@link count} for the shape all eight share. */
	max(columns: AggregateColumns, alias?: string): this;
	max(columns: AggregateColumnsMap): this;
	max(columns: AggregateColumns | AggregateColumnsMap, alias?: string): this {
		return this.#projectAggregate("MAX", columns, alias, false);
	}

	/**
	 * Project a correlated `COUNT(*)` of a relation as an extra column. Default
	 * alias is `${relationName}_count`; override by calling `.as('alias')` inside
	 * the optional callback. The count lands on `entity.$extras[alias]`.
	 *
	 *     userRepo.query().withCount('posts')                               // → $extras.posts_count
	 *     userRepo.query().withCount('posts', q => q.where('published', true))
	 *     userRepo.query().withCount('posts', q => q.as('published_count').where('published', true))
	 */
	withCount(
		relationName: string,
		callback?: (query: ModelQuery<BaseEntity>) => void,
	): this {
		this.#selectSubqueries.push(
			this.#buildRelationSubquery(
				relationName,
				callback,
				"count",
				`${relationName}_count`,
			),
		);
		return this;
	}

	/**
	 * Project any aggregate (sum/avg/min/max/count) of a relation as an extra column.
	 * The callback MUST set the aggregate via `.sum('col')` / `.avg(...)` etc. and
	 * typically also set an alias via `.as('name')`.
	 *
	 *     userRepo.query().withAggregate('posts', q => q.sum('views').as('total_views'))
	 */
	withAggregate(
		relationName: string,
		callback: (query: ModelQuery<BaseEntity>) => void,
	): this {
		this.#selectSubqueries.push(
			this.#buildRelationSubquery(
				relationName,
				callback,
				"aggregate",
				relationName,
			),
		);
		return this;
	}

	/** ORDER BY a column, a `db.ref()` fragment, or an array of terms (Lucid/Knex `orderBy`). */
	orderBy(column: string | RawSql, direction?: "asc" | "desc"): this;
	orderBy(
		terms: Array<string | { column: string; order?: "asc" | "desc" }>,
	): this;
	orderBy(
		columnOrTerms:
			| string
			| RawSql
			| Array<string | { column: string; order?: "asc" | "desc" }>,
		direction: "asc" | "desc" = "asc",
	): this {
		// A raw fragment (e.g. `db.ref('posts.created_at')`) orders verbatim.
		if (columnOrTerms instanceof RawSql) {
			this.#assertFragmentAllowed("orderBy(db.raw)", columnOrTerms);
			const dir = direction === "desc" ? "DESC" : "ASC";
			// The fragment's bindings travel with it: dropped here, a
			// `db.raw('field(id, ?)', [3])` reached the server unbound.
			const resolved = rawForDialect(columnOrTerms, this.#dialect);
			this.#orderBys.push(
				new RawSql(`${resolved.sql} ${dir}`, resolved.params),
			);
			return this;
		}
		if (Array.isArray(columnOrTerms)) {
			for (const t of columnOrTerms) {
				const [col, dir] =
					typeof t === "string"
						? [t, "asc" as const]
						: [t.column, t.order ?? "asc"];
				this.#orderBys.push({
					column: this.#resolveColumn(col),
					direction: dir,
				});
			}
			return this;
		}
		this.#orderBys.push({
			column: this.#resolveColumn(columnOrTerms),
			direction,
		});
		return this;
	}

	/**
	 * `ORDER BY <raw fragment>` (Lucid/Knex `orderByRaw`) — for orderings with
	 * no typed form: `NULLS LAST`, `RANDOM()`, a CASE expression, a computed
	 * alias.
	 *
	 *     query.orderBy('rank').orderByRaw('created_at DESC NULLS LAST')
	 *
	 * The fragment keeps its position among the plain `orderBy` terms.
	 *
	 * **Strict mode**: like {@link whereRaw}, this throws when
	 * `setAtlasStrictMode(true)` (or `ATLAS_STRICT`) is on.
	 *
	 * @unsafe Raw SQL fragment — never concatenate user input into `sql`.
	 */
	orderByRaw(sql: string, bindings: readonly unknown[] = []): this {
		this.#assertRawAllowed("orderByRaw");
		this.#orderBys.push(new RawSql(sql, [...bindings]));
		return this;
	}

	/**
	 * `GROUP BY col1, col2, …` (AdonisJS/Lucid `groupBy`). Columns are resolved
	 * through the entity's column map (camelCase → snake_case) like `orderBy`.
	 * For a grouping expression with no typed form, see {@link groupByRaw}.
	 */
	groupBy(...columns: string[]): this {
		for (const c of columns) this.#groupBy.push(this.#resolveColumn(c));
		return this;
	}

	/**
	 * `GROUP BY <raw fragment>` (Lucid/Knex `groupByRaw`) — for groupings with
	 * no typed form, e.g. `DATE_TRUNC('day', created_at)`.
	 *
	 * The fragment keeps its position among the plain `groupBy` terms.
	 *
	 * **Strict mode**: like {@link whereRaw}, this throws when
	 * `setAtlasStrictMode(true)` (or `ATLAS_STRICT`) is on.
	 *
	 * @unsafe Raw SQL fragment — never concatenate user input into `sql`.
	 */
	groupByRaw(sql: string, bindings: readonly unknown[] = []): this {
		this.#assertRawAllowed("groupByRaw");
		this.#groupBy.push(new RawSql(sql, [...bindings]));
		return this;
	}

	/**
	 * `HAVING <col> <op> ?` — applied after `groupBy` (AdonisJS/Lucid `having`).
	 * A bare model property is resolved through the entity column map (honouring
	 * `@Column({ columnName })`) via {@link #resolveHavingCol}; an aggregate
	 * expression (`COUNT(*)`, `SUM(col)`, …) or a result alias is left verbatim so
	 * `having` can still reference `withCount`/`withAggregate` aliases.
	 *
	 * Also takes a callback, whose clauses are parenthesised as one group
	 * (`having((q) => q.having(a).orHaving(b))`), or a `db.raw()` fragment,
	 * subject to strict mode like {@link havingRaw}.
	 */
	having(callback: HavingCallback): this;
	having(fragment: RawSql): this;
	having(column: string, operator: string, value: unknown): this;
	having(
		columnOrGroup: string | HavingCallback | RawSql,
		operator?: string,
		value?: unknown,
	): this {
		return this.#addHaving("and", columnOrGroup, operator, value);
	}

	/** Alias of {@link having} (Lucid parity). */
	andHaving(callback: HavingCallback): this;
	andHaving(fragment: RawSql): this;
	andHaving(column: string, operator: string, value: unknown): this;
	andHaving(
		columnOrGroup: string | HavingCallback | RawSql,
		operator?: string,
		value?: unknown,
	): this {
		return this.#addHaving("and", columnOrGroup, operator, value);
	}

	/** `OR HAVING …` — OR-combined {@link having}, in every form it takes. */
	orHaving(callback: HavingCallback): this;
	orHaving(fragment: RawSql): this;
	orHaving(column: string, operator: string, value: unknown): this;
	orHaving(
		columnOrGroup: string | HavingCallback | RawSql,
		operator?: string,
		value?: unknown,
	): this {
		return this.#addHaving("or", columnOrGroup, operator, value);
	}

	#addHaving(
		type: "and" | "or",
		columnOrGroup: string | HavingCallback | RawSql,
		operator: string | undefined,
		value: unknown,
	): this {
		if (typeof columnOrGroup === "function") {
			const scratch = this.#freshQuery();
			columnOrGroup(scratch);
			this.#having.push({ kind: "group", conditions: scratch.#having, type });
			return this;
		}
		if (columnOrGroup instanceof RawSql) {
			this.#assertFragmentAllowed(
				type === "or" ? "orHaving(db.raw)" : "having(db.raw)",
				columnOrGroup,
			);
			const resolved = rawForDialect(columnOrGroup, this.#dialect);
			this.#having.push({
				kind: "raw",
				sql: resolved.sql,
				bindings: resolved.params,
				type,
			});
			return this;
		}
		this.#having.push({
			column: this.#resolveHavingCol(columnOrGroup),
			operator: operator ?? "=",
			value: this.#prep(columnOrGroup, value),
			type,
		});
		return this;
	}

	/** HAVING col IS NULL (Lucid/Knex `havingNull`). */
	havingNull(column: string): this {
		return this.#pushHaving("and", column, "IS NULL", null);
	}

	/** Alias of {@link havingNull} (Lucid parity). */
	andHavingNull(column: string): this {
		return this.havingNull(column);
	}

	/** OR col IS NULL in HAVING (Lucid/Knex `orHavingNull`). */
	orHavingNull(column: string): this {
		return this.#pushHaving("or", column, "IS NULL", null);
	}

	/** HAVING col IS NOT NULL (Lucid/Knex `havingNotNull`). */
	havingNotNull(column: string): this {
		return this.#pushHaving("and", column, "IS NOT NULL", null);
	}

	/** Alias of {@link havingNotNull} (Lucid parity). */
	andHavingNotNull(column: string): this {
		return this.havingNotNull(column);
	}

	/** OR col IS NOT NULL in HAVING (Lucid/Knex `orHavingNotNull`). */
	orHavingNotNull(column: string): this {
		return this.#pushHaving("or", column, "IS NOT NULL", null);
	}

	/** HAVING col IN (...) (Lucid/Knex `havingIn`). */
	havingIn(column: string, values: unknown[]): this {
		return this.#pushHaving("and", column, "IN", [...values]);
	}

	/** Alias of {@link havingIn} (Lucid parity). */
	andHavingIn(column: string, values: unknown[]): this {
		return this.havingIn(column, values);
	}

	/** OR col IN (...) in HAVING (Lucid/Knex `orHavingIn`). */
	orHavingIn(column: string, values: unknown[]): this {
		return this.#pushHaving("or", column, "IN", [...values]);
	}

	/** HAVING col NOT IN (...) (Lucid/Knex `havingNotIn`). */
	havingNotIn(column: string, values: unknown[]): this {
		return this.#pushHaving("and", column, "NOT IN", [...values]);
	}

	/** Alias of {@link havingNotIn} (Lucid parity). */
	andHavingNotIn(column: string, values: unknown[]): this {
		return this.havingNotIn(column, values);
	}

	/** OR col NOT IN (...) in HAVING (Lucid/Knex `orHavingNotIn`). */
	orHavingNotIn(column: string, values: unknown[]): this {
		return this.#pushHaving("or", column, "NOT IN", [...values]);
	}

	/** HAVING col BETWEEN ? AND ? (Lucid/Knex `havingBetween`). */
	havingBetween(column: string, range: readonly [unknown, unknown]): this {
		return this.#pushHaving(
			"and",
			column,
			"BETWEEN",
			betweenBounds(column, range),
		);
	}

	/** Alias of {@link havingBetween} (Lucid parity). */
	andHavingBetween(column: string, range: readonly [unknown, unknown]): this {
		return this.havingBetween(column, range);
	}

	/** OR col BETWEEN ? AND ? in HAVING (Lucid/Knex `orHavingBetween`). */
	orHavingBetween(column: string, range: readonly [unknown, unknown]): this {
		return this.#pushHaving(
			"or",
			column,
			"BETWEEN",
			betweenBounds(column, range),
		);
	}

	/** HAVING col NOT BETWEEN ? AND ? (Lucid/Knex `havingNotBetween`). */
	havingNotBetween(column: string, range: readonly [unknown, unknown]): this {
		return this.#pushHaving(
			"and",
			column,
			"NOT BETWEEN",
			betweenBounds(column, range),
		);
	}

	/** Alias of {@link havingNotBetween} (Lucid parity). */
	andHavingNotBetween(
		column: string,
		range: readonly [unknown, unknown],
	): this {
		return this.havingNotBetween(column, range);
	}

	/** OR col NOT BETWEEN ? AND ? in HAVING (Lucid/Knex `orHavingNotBetween`). */
	orHavingNotBetween(column: string, range: readonly [unknown, unknown]): this {
		return this.#pushHaving(
			"or",
			column,
			"NOT BETWEEN",
			betweenBounds(column, range),
		);
	}

	/** Push a HAVING entry with a raw (non-`#prep`'d) value — for IN/BETWEEN/NULL. */
	#pushHaving(
		type: "and" | "or",
		column: string,
		operator: string,
		value: unknown,
	): this {
		this.#having.push({
			column: this.#resolveHavingCol(column),
			operator,
			value,
			type,
		});
		return this;
	}

	// ─── HAVING EXISTS ────────────────────────────────────────
	//
	// Filters GROUPS by something outside the aggregate. The subquery is another
	// ModelQuery, or a callback building one on this model; correlate it to the
	// outer table with `whereColumn`, as with {@link whereExists}.

	/** `HAVING EXISTS (subquery)` (Lucid parity). */
	havingExists(subquery: UnionArg): this {
		return this.#pushHavingExists("and", false, subquery);
	}

	/** Alias of {@link havingExists} (Lucid parity). */
	andHavingExists(subquery: UnionArg): this {
		return this.havingExists(subquery);
	}

	/** `OR EXISTS (subquery)` in HAVING (Lucid parity). */
	orHavingExists(subquery: UnionArg): this {
		return this.#pushHavingExists("or", false, subquery);
	}

	/** `HAVING NOT EXISTS (subquery)` (Lucid parity). */
	havingNotExists(subquery: UnionArg): this {
		return this.#pushHavingExists("and", true, subquery);
	}

	/** Alias of {@link havingNotExists} (Lucid parity). */
	andHavingNotExists(subquery: UnionArg): this {
		return this.havingNotExists(subquery);
	}

	/** `OR NOT EXISTS (subquery)` in HAVING (Lucid parity). */
	orHavingNotExists(subquery: UnionArg): this {
		return this.#pushHavingExists("or", true, subquery);
	}

	#pushHavingExists(
		type: "and" | "or",
		negated: boolean,
		subquery: UnionArg,
	): this {
		this.#having.push({
			type,
			kind: "exists",
			negated,
			subquery: this.#resolveUnion(subquery).#buildSpec(),
		});
		return this;
	}

	/**
	 * Resolve a HAVING column: a bare model property maps to its DB column
	 * (honouring `@Column({ columnName })`), but an aggregate expression
	 * (`COUNT(*)`), a result alias, or any unknown bare identifier is left verbatim
	 * so `having` can still reference `withCount`/`withAggregate` aliases.
	 */
	#resolveHavingCol(column: string): string {
		if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(column)) return column;
		try {
			return this.#resolveColumn(column);
		} catch {
			return column;
		}
	}

	/**
	 * **⚠ UNSAFE** — append a raw SQL `HAVING` fragment with `?` bindings
	 * (AdonisJS/Lucid `havingRaw`). The Rust compiler re-indexes the placeholders;
	 * everything else in `sql` is trusted verbatim. All values must go through
	 * `bindings`.
	 *
	 * @unsafe Raw SQL fragment — never concatenate user input into `sql`.
	 */
	havingRaw(sql: string, bindings: readonly unknown[] = []): this {
		// Same strict-mode gate as whereRaw()/joinRaw() — havingRaw is a raw-SQL
		// surface, so prod hardening must be able to neutralise it too.
		if (isAtlasStrictMode() && !isInternalBypass()) {
			throw new E_STRICT_MODE(
				"havingRaw() is disabled in Atlas strict mode. " +
					"Use having(column, operator, value) instead.",
			);
		}
		this.#having.push({
			kind: "raw",
			sql,
			bindings: [...bindings],
			type: "and",
		});
		return this;
	}

	/** Alias of {@link havingRaw} (Lucid parity). Subject to the same strict-mode gate. */
	andHavingRaw(sql: string, bindings: readonly unknown[] = []): this {
		return this.havingRaw(sql, bindings);
	}

	/**
	 * `OR <raw fragment>` in HAVING (Lucid `orHavingRaw`).
	 *
	 * @unsafe Raw SQL fragment — never concatenate user input into `sql`.
	 * Subject to the same strict-mode gate as {@link havingRaw}.
	 */
	orHavingRaw(sql: string, bindings: readonly unknown[] = []): this {
		this.#assertRawAllowed("orHavingRaw");
		this.#having.push({
			kind: "raw",
			sql,
			bindings: [...bindings],
			type: "or",
		});
		return this;
	}

	/**
	 * `UNION (<query>)` (AdonisJS/Lucid `union`). The other query is compiled and
	 * appended as a parenthesised UNION branch; its bindings are re-indexed into
	 * the outer parameter list.
	 */
	union(query: UnionArg): this {
		this.#unions.push({ query: this.#resolveUnion(query), all: false });
		return this;
	}

	/** `UNION ALL (<query>)` — duplicate-preserving {@link union}. */
	unionAll(query: UnionArg): this {
		this.#unions.push({ query: this.#resolveUnion(query), all: true });
		return this;
	}

	/** `INTERSECT (<query>)` — rows present in both (Lucid/Knex `intersect`). */
	intersect(query: UnionArg): this {
		this.#unions.push({
			query: this.#resolveUnion(query),
			all: false,
			op: "intersect",
		});
		return this;
	}

	/**
	 * `INTERSECT ALL (<query>)` — duplicate-preserving {@link intersect}.
	 *
	 * Postgres and MySQL only: SQLite's compound operators are UNION, UNION ALL,
	 * INTERSECT and EXCEPT — there is no INTERSECT ALL — so the compiler raises
	 * `E_UNSUPPORTED` there rather than emitting a syntax error.
	 */
	intersectAll(query: UnionArg): this {
		this.#unions.push({
			query: this.#resolveUnion(query),
			all: true,
			op: "intersect",
		});
		return this;
	}

	/** `EXCEPT (<query>)` — rows in this query but not the other (Lucid/Knex `except`). */
	except(query: UnionArg): this {
		this.#unions.push({
			query: this.#resolveUnion(query),
			all: false,
			op: "except",
		});
		return this;
	}

	/** `EXCEPT ALL (<query>)` — duplicate-preserving {@link except}. Not on SQLite; see {@link intersectAll}. */
	exceptAll(query: UnionArg): this {
		this.#unions.push({
			query: this.#resolveUnion(query),
			all: true,
			op: "except",
		});
		return this;
	}

	/** A compound-query arg — an explicit ModelQuery OR a callback building one on this model. */
	#resolveUnion(query: UnionArg): ModelQuery<BaseEntity> {
		if (typeof query !== "function") return query;
		const sub = this.#freshQuery();
		query(sub);
		return sub;
	}

	/** A fresh, empty query on the SAME model + connection (for compound callbacks). */
	#freshQuery(): ModelQuery<BaseEntity> {
		return new ModelQuery<BaseEntity>(
			this.#tableName,
			this.#db,
			this.#hydrateFn,
			this.#entityClass,
			this.#resolveColumn,
			this.#softDeletes,
			this.#dialect,
			this.#prepareValue,
			this.#onDomainEvents,
		);
	}

	/**
	 * `WITH <name> AS (<query>)` — register a Common Table Expression
	 * (AdonisJS/Lucid `with`). The CTE name is validated as an identifier; the
	 * sub-query is compiled and its bindings are re-indexed into the outer list.
	 */
	with(name: string, query: UnionArg): this {
		return this.#pushCte("with", name, query, {});
	}

	/**
	 * `WITH RECURSIVE <name> AS (<query>)` — a self-referencing CTE
	 * (Lucid/Knex `withRecursive`), for trees and graph walks.
	 *
	 * RECURSIVE is a property of the WITH clause rather than of one CTE, so a
	 * single recursive entry makes the whole clause recursive — which is what
	 * all three dialects require. Mixing `with()` and `withRecursive()` is fine.
	 *
	 * The recursive term itself is a `UNION`/`UNION ALL` inside `query`, e.g.
	 * an anchor `SELECT` unioned with a select that references `<name>`.
	 */
	withRecursive(name: string, query: UnionArg, columns?: string[]): this {
		return this.#pushCte("withRecursive", name, query, {
			recursive: true,
			columns,
		});
	}

	/**
	 * `WITH <name> AS MATERIALIZED (<query>)` — force the CTE to be evaluated
	 * once and stashed (Lucid/Knex `withMaterialized`).
	 *
	 * Postgres 12+ and SQLite 3.35+ only; MySQL has no such hint and the
	 * compiler raises `E_UNSUPPORTED` rather than emitting a syntax error.
	 */
	withMaterialized(name: string, query: UnionArg): this {
		return this.#pushCte("withMaterialized", name, query, {
			materialized: true,
		});
	}

	/** `WITH <name> AS NOT MATERIALIZED (<query>)` — let it be inlined (Lucid/Knex `withNotMaterialized`). See {@link withMaterialized}. */
	withNotMaterialized(name: string, query: UnionArg): this {
		return this.#pushCte("withNotMaterialized", name, query, {
			materialized: false,
		});
	}

	#pushCte(
		method: string,
		name: string,
		query: UnionArg,
		options: {
			recursive?: boolean;
			materialized?: boolean;
			columns?: string[];
		},
	): this {
		if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(name)) {
			throw new E_ATLAS_INVALID_CTE_NAME([
				`${method}(): CTE name '${name}' is not a valid identifier`,
			]);
		}
		this.#ctes.push({ name, query: this.#resolveUnion(query), ...options });
		return this;
	}

	/**
	 * `@ManyToMany` only — project EXTRA pivot columns at query time (AdonisJS/Lucid
	 * `pivotColumns([...])`), on top of any declared in the relation decorator. Read
	 * off each loaded relation as `$extras.pivot_<col>`. Inert on non-m2m relations.
	 *
	 *     userRepo.query().preload('skills', q => q.pivotColumns(['notes']))
	 */
	pivotColumns(columns: string[]): this {
		this.#extraPivotColumns.push(...columns);
		return this;
	}

	/**
	 * `@ManyToMany` only — filter loaded relations by a PIVOT-table column
	 * (AdonisJS/Lucid `wherePivot`). Recorded separately from the related-table
	 * WHEREs and applied to the pivot lookup query by the m2m preload resolver;
	 * inert on non-m2m relations.
	 *
	 *     userRepo.query().preload('roles', q => q.wherePivot('active', true))
	 */
	wherePivot(column: string, value: unknown): this;
	wherePivot(column: string, operator: string, value: unknown): this;
	wherePivot(column: string, ...rest: unknown[]): this {
		return this.#pushPivot("and", column, rest);
	}

	/** Alias of {@link wherePivot} (Lucid parity) — pivot filters already AND together. */
	andWherePivot(column: string, value: unknown): this;
	andWherePivot(column: string, operator: string, value: unknown): this;
	andWherePivot(column: string, ...rest: unknown[]): this {
		return this.#pushPivot("and", column, rest);
	}

	/**
	 * `@ManyToMany` only — OR form of {@link wherePivot} (Lucid parity).
	 *
	 * The pivot filters are compiled as a parenthesised group, so an OR joins
	 * the other pivot filters and cannot escape the `pivot_fk IN (parents)`
	 * scoping that makes the preload correct.
	 */
	orWherePivot(column: string, value: unknown): this;
	orWherePivot(column: string, operator: string, value: unknown): this;
	orWherePivot(column: string, ...rest: unknown[]): this {
		return this.#pushPivot("or", column, rest);
	}

	/** `@ManyToMany` only — `WHERE <pivotCol> IN (...)` on the pivot table (AdonisJS Lucid `whereInPivot`). */
	whereInPivot(column: string, values: readonly unknown[]): this {
		return this.#pushPivotOp("and", column, "IN", [...values]);
	}

	/** Alias of {@link whereInPivot} (Lucid parity). */
	andWhereInPivot(column: string, values: readonly unknown[]): this {
		return this.#pushPivotOp("and", column, "IN", [...values]);
	}

	/** `@ManyToMany` only — OR form of {@link whereInPivot} (Lucid parity). */
	orWhereInPivot(column: string, values: readonly unknown[]): this {
		return this.#pushPivotOp("or", column, "IN", [...values]);
	}

	/** Alias of {@link whereInPivot} kept for the earlier atlas name. */
	wherePivotIn(column: string, values: readonly unknown[]): this {
		return this.whereInPivot(column, values);
	}

	/**
	 * `@ManyToMany` only — negated pivot filter (AdonisJS Lucid `whereNotPivot`).
	 * `whereNotPivot(col, value)` → `col != value`; `whereNotPivot(col, op, value)`
	 * → the negated comparison (`whereNotPivot('proficiency', '>=', 4)` → `< 4`).
	 */
	whereNotPivot(column: string, value: unknown): this;
	whereNotPivot(column: string, operator: string, value: unknown): this;
	whereNotPivot(column: string, ...rest: unknown[]): this {
		return this.#pushNotPivot("and", column, rest);
	}

	/** Alias of {@link whereNotPivot} (Lucid parity). Operator form supported too. */
	andWhereNotPivot(column: string, value: unknown): this;
	andWhereNotPivot(column: string, operator: string, value: unknown): this;
	andWhereNotPivot(column: string, ...rest: unknown[]): this {
		return this.#pushNotPivot("and", column, rest);
	}

	/** `@ManyToMany` only — OR form of {@link whereNotPivot} (Lucid parity). */
	orWhereNotPivot(column: string, value: unknown): this;
	orWhereNotPivot(column: string, operator: string, value: unknown): this;
	orWhereNotPivot(column: string, ...rest: unknown[]): this {
		return this.#pushNotPivot("or", column, rest);
	}

	/** `@ManyToMany` only — `WHERE <pivotCol> NOT IN (...)` on the pivot table (AdonisJS Lucid `whereNotInPivot`). */
	whereNotInPivot(column: string, values: readonly unknown[]): this {
		return this.#pushPivotOp("and", column, "NOT IN", [...values]);
	}

	/** Alias of {@link whereNotInPivot} (Lucid parity). */
	andWhereNotInPivot(column: string, values: readonly unknown[]): this {
		return this.#pushPivotOp("and", column, "NOT IN", [...values]);
	}

	/** `@ManyToMany` only — OR form of {@link whereNotInPivot} (Lucid parity). */
	orWhereNotInPivot(column: string, values: readonly unknown[]): this {
		return this.#pushPivotOp("or", column, "NOT IN", [...values]);
	}

	/** `@ManyToMany` only — `WHERE <pivotCol> IS NULL` on the pivot table (Lucid `whereNullPivot`). */
	whereNullPivot(column: string): this {
		return this.#pushPivotOp("and", column, "IS NULL", null);
	}

	/** Alias of {@link whereNullPivot} (Lucid parity). */
	andWhereNullPivot(column: string): this {
		return this.#pushPivotOp("and", column, "IS NULL", null);
	}

	/** `@ManyToMany` only — OR form of {@link whereNullPivot} (Lucid parity). */
	orWhereNullPivot(column: string): this {
		return this.#pushPivotOp("or", column, "IS NULL", null);
	}

	/** `@ManyToMany` only — `WHERE <pivotCol> IS NOT NULL` on the pivot table (Lucid `whereNotNullPivot`). */
	whereNotNullPivot(column: string): this {
		return this.#pushPivotOp("and", column, "IS NOT NULL", null);
	}

	/** Alias of {@link whereNotNullPivot} (Lucid parity). */
	andWhereNotNullPivot(column: string): this {
		return this.#pushPivotOp("and", column, "IS NOT NULL", null);
	}

	/** `@ManyToMany` only — OR form of {@link whereNotNullPivot} (Lucid parity). */
	orWhereNotNullPivot(column: string): this {
		return this.#pushPivotOp("or", column, "IS NOT NULL", null);
	}

	/** Shared `(column, value)` / `(column, operator, value)` overload split for the pivot filters. */
	#pushPivot(
		type: "and" | "or",
		column: string,
		rest: readonly unknown[],
	): this {
		const { operator, value } = comparisonTail(rest);
		return this.#pushPivotOp(type, column, operator, value);
	}

	/** The negated split: `(col, value)` → `!=`, `(col, op, value)` → the inverse operator. */
	#pushNotPivot(
		type: "and" | "or",
		column: string,
		rest: readonly unknown[],
	): this {
		const { operator, value } = comparisonTail(rest);
		return this.#pushPivotOp(type, column, negateOperator(operator), value);
	}

	#pushPivotOp(
		type: "and" | "or",
		column: string,
		operator: string,
		value: unknown,
	): this {
		const op = operator.trim().toUpperCase();
		if (!PIVOT_OPERATORS.has(op)) {
			throw new E_ATLAS_INVALID_OPERATOR([
				`wherePivot: operator '${operator}' is not allowed. Use one of ${[...PIVOT_OPERATORS].join(", ")}.`,
			]);
		}
		const isNullTest = op === "IS NULL" || op === "IS NOT NULL";
		if (!isNullTest && value === undefined) {
			throw new E_ATLAS_UNDEFINED_BINDING(
				`wherePivot('${column}') has no value: a query value cannot be undefined.`,
				"Use whereNullPivot() to match NULL.",
			);
		}
		this.#pivotWheres.push({ column, operator: op, value, type });
		return this;
	}

	/** Read-only accessor for pivot constraints — consumed by the m2m preload resolver. */
	get pivotConstraints(): ReadonlyArray<{
		column: string;
		operator: string;
		value: unknown;
		type: "and" | "or";
	}> {
		return this.#pivotWheres;
	}

	/** Read-only accessor for query-time pivot columns — consumed by the m2m preload resolver. */
	get pivotColumnRequests(): readonly string[] {
		return this.#extraPivotColumns;
	}

	limit(n: number): this {
		// Guard here with a clear message — the Rust spec types limit as
		// u64, so a negative/non-integer otherwise surfaces as a cryptic
		// serde deserialization error at compile time.
		this.#limit = assertRowCount("limit", n);
		return this;
	}

	/**
	 * In a has-many preload callback, cap the related rows PER PARENT (Lucid
	 * `groupLimit`) — a plain `.limit()` caps the whole result set across parents.
	 * Compiled with a `ROW_NUMBER() OVER (PARTITION BY <fk> …)` window. Pair with
	 * {@link groupOrderBy} to pick which N per parent.
	 */
	groupLimit(n: number): this {
		if (!Number.isInteger(n) || n < 0) {
			throw new E_ATLAS_INVALID_GROUP_LIMIT([n]);
		}
		this.#groupLimit = n;
		return this;
	}

	/** ORDER BY for the {@link groupLimit} per-parent window (Lucid `groupOrderBy`). */
	groupOrderBy(column: string, direction: "asc" | "desc" = "asc"): this {
		this.#groupOrderBy = { column, direction };
		return this;
	}

	offset(n: number): this {
		this.#offset = assertRowCount("offset", n);
		return this;
	}

	/** Execute and return the first matching entity or null. Fires beforeFind/afterFind. */
	async first(): Promise<T | null> {
		this.#limit = 1;
		await fireHooks(this.#entityClass, "beforeFind", this.wrapExisting());
		// Bypass exec() so the multi-row beforeFetch/afterFetch hooks don't ALSO
		// fire — first() is the single-row terminal and owns beforeFind/afterFind.
		const result = (await this.#doExec())[0] ?? null;
		await fireHooks(this.#entityClass, "afterFind", result);
		return result;
	}

	/** Execute and return the first matching entity or throw. */
	async firstOrFail(): Promise<T> {
		const result = await this.first();
		if (!result) throw new E_ROW_NOT_FOUND(this.#entityClass);
		return result;
	}

	/**
	 * Return the single matching row, or throw if there are zero OR more than one
	 * (AdonisJS/Laravel `sole`). Use when exactly one row is a correctness
	 * invariant — a second match signals a bug the silent `first()` would hide.
	 */
	async sole(): Promise<T> {
		const rows = await this.limit(2).exec();
		if (rows.length === 0) {
			throw new E_ROW_NOT_FOUND(this.#entityClass);
		}
		if (rows.length > 1) {
			throw new E_ATLAS_MULTIPLE_ROWS([this.#tableName]);
		}
		const [only] = rows;
		if (only === undefined) {
			throw new E_ATLAS_INTERNAL([
				`Expected exactly one ${this.#tableName} but the query matched none (sole()).`,
			]);
		}
		return only;
	}

	/**
	 * Thenable — `await someQuery` is equivalent to `await someQuery.exec()`.
	 * A chain like `await repo.query().where('active', true).orderBy('id')`
	 * works without an explicit `.exec()` thanks to this method.
	 *
	 * Idempotent: `exec()` memoizes its promise, so awaiting the same builder
	 * twice — or any Promise-like assimilation (Promise.resolve, Promise.all,
	 * vitest's `.resolves` matcher, instrumentation libs that probe `.then`,
	 * dynamic-import unwrap) — shares one SQL round-trip. Call `.clone()` to
	 * get a fresh builder that re-executes.
	 */
	// biome-ignore lint/suspicious/noThenProperty: thenable IS the public API — `await someQuery` is the documented ergonomic for the builder. Removing `.then` breaks every call site.
	then<TResult1 = T[], TResult2 = never>(
		onfulfilled?:
			| ((value: T[]) => TResult1 | PromiseLike<TResult1>)
			| null
			| undefined,
		onrejected?:
			| ((reason: unknown) => TResult2 | PromiseLike<TResult2>)
			| null
			| undefined,
	): Promise<TResult1 | TResult2> {
		return this.exec().then(onfulfilled, onrejected);
	}

	/**
	 * The rest of the promise protocol, so a builder is not a half-promise.
	 *
	 * `await query` worked while `query.catch(fn)` and `query.finally(fn)` threw
	 * "not a function" — a value that answers to `then` and nothing else
	 * surprises anyone who treats it as the promise it looks like. Lucid's
	 * builder carries all three.
	 */
	catch<TResult = never>(
		onrejected?: ((reason: unknown) => TResult | PromiseLike<TResult>) | null,
	): Promise<T[] | TResult> {
		return this.exec().catch(onrejected);
	}

	finally(onfinally?: (() => void) | null): Promise<T[]> {
		return this.exec().finally(onfinally);
	}

	/** Build the spec object that gets sent to the Rust compiler. Extracted so whereHas can reuse it for sub-queries. */
	/**
	 * DB column backing the soft-delete `deletedAt` property — honours a
	 * `@Column({ columnName })` override and the naming strategy, read straight
	 * from the entity metadata
	 * (not the resolver callback, which is identity for subqueries/preloads).
	 */
	#deletedAtColumn(): string {
		return columnOfProperty(this.#entityClass, "deletedAt");
	}

	#buildSpec(): SelectSpec {
		// `SKIP LOCKED` / `NOWAIT` are meaningless without a base row lock — and the
		// compiler emits the lock clause only when a base mode is set, so a lone
		// modifier would be a SILENT no-op (dangerous for job-queue polling that
		// believes it skips locked rows). Fail loud instead. Order-independent: this
		// fires whether the modifier was chained before or after the base lock.
		if (this.#lockModifier && !this.#lockMode) {
			throw new E_ATLAS_INVALID_LOCK([this.#lockModifier]);
		}
		// With a JOIN and the default `SELECT *`, scope the projection to the base
		// table's declared columns so joined columns can't clobber the model's fields
		// (e.g. `users.id` overwriting `orders.id`) and corrupt the hydrated entity —
		// AdonisJS/Lucid selects the model's own columns. Explicit `select()` wins.
		// Nothing named the projection at all — neither a plain column nor a raw
		// fragment. This is the only state the `*` fallback answers for.
		const namesNothing =
			this.#select.length === 0 && this.#selectRaw.length === 0;
		let selectCols = this.#select;
		if (this.#joins.length > 0 && namesNothing) {
			const entityClass = this.#entityClass;
			const cols = getColumnMetadata(entityClass).map(
				(c) => `${this.#tableName}.${columnNameOf(entityClass, c)}`,
			);
			if (cols.length > 0) selectCols = cols;
		} else if (
			selectCols.length > 0 &&
			selectCols.every((c) => /^[A-Za-z_][A-Za-z0-9_.]*$/.test(c))
		) {
			// A partial `select()` of PLAIN columns that omits the primary key would
			// hydrate a persisted entity with no PK — a later save() would then INSERT
			// instead of UPDATE (double-write / unique violation / spurious
			// beforeCreate). Auto-include the (base-table-qualified) PK so model
			// entities stay saveable. Aggregate/alias/expression selects are left
			// untouched — use `.pojo()` for those.
			const pkProp = getPrimaryKey(this.#entityClass);
			if (pkProp) {
				const pkCol = columnOfProperty(this.#entityClass, pkProp);
				// The PK counts as present ONLY as the bare column or the BASE-table-
				// qualified column. A joined `other.id` must NOT satisfy it (its leaf
				// collides with the PK name but it's a different table's row) — otherwise
				// we'd skip adding `base.id` and hydrate the wrong PK, corrupting a later
				// save(). Appended last, `base.id` also wins the duplicate result key
				// (rows collect in column order, last-wins) so the base row's PK hydrates.
				const baseQualifiedPk = `${this.#tableName}.${pkCol}`;
				if (!selectCols.some((c) => c === pkCol || c === baseQualifiedPk)) {
					selectCols = [...selectCols, baseQualifiedPk];
				}
			}
		}
		// The fallback, last: a JOIN whose entity declares no column, or a query
		// that named nothing, still has to select something.
		if (selectCols.length === 0 && this.#selectRaw.length === 0)
			selectCols = ["*"];

		const wheres = this.#guardedWheres();

		return {
			kind: "select",
			table: this.#tableName,
			select: selectCols,
			selectSubqueries: this.#selectSubqueries,
			selectRaw: this.#selectRaw,
			wheres,
			orderBy: this.#orderBys.map((t) => tagOrderBy(t, this.#dialect)),
			groupBy: this.#groupBy.map((t) => tagGroupBy(t, this.#dialect)),
			having: this.#having,
			limit: this.#limit ?? null,
			offset: this.#offset ?? null,
			distinct: this.#distinct,
			distinctOn: this.#distinctOn,
			ctes: this.#compiledCtes(),
			unions: this.#unions.map((u) => {
				const { sql, params } = u.query.#compiledNative();
				return { sql, params, all: u.all, op: u.op ?? null };
			}),
			joins: this.#joins,
			lockMode: this.#lockMode
				? this.#lockModifier
					? `${this.#lockMode} ${this.#lockModifier}`
					: this.#lockMode
				: null,
		};
	}

	/**
	 * Native compiled `{ sql, params }` (Postgres `$N`) — the form atlas executes
	 * and embeds inside parent queries. Public `toSQL()` normalizes to Knex `?`.
	 */
	#compiledNative(): { sql: string; params: unknown[] } {
		const compiled = compileStatementNative(this.#buildSpec(), this.#dialect);
		const sql = this.#commentPrefix() + onlyStatement(compiled);
		return { sql, params: compiled.params };
	}

	/**
	 * Build SQL via the Rust query compiler (Lucid `toSQL`). `.sql` uses `?`
	 * placeholders (Knex-normalized, like Lucid); `.toNative()` yields the native
	 * form. Returns `bindings` (Lucid's name) and `params` (atlas's) — same array.
	 */
	toSQL(): CompiledStatement {
		const { sql, params } = this.#compiledNative();
		return compiledStatement(sql, params);
	}

	/** `{ sql, bindings }` — the compiled native query (Lucid/Knex `toNative`). */
	toNative(): { sql: string; bindings: unknown[] } {
		const { sql, params } = this.#compiledNative();
		return { sql, bindings: params };
	}

	/** The model class this query targets (Adonis Lucid `query.model`). */
	get model(): new () => T {
		return this.#entityClass;
	}

	/** Apply `cb` only on the given dialect(s) (Lucid `ifDialect`; Lucid names accepted). */
	ifDialect(
		dialect: DialectName | DialectName[],
		cb: (query: this) => void,
	): this {
		const set = (Array.isArray(dialect) ? dialect : [dialect]).map(
			normalizeDialect,
		);
		if (set.includes(this.#dialect)) cb(this);
		return this;
	}

	/** Apply `cb` on every dialect EXCEPT the given one(s) (Lucid `unlessDialect`). */
	unlessDialect(
		dialect: DialectName | DialectName[],
		cb: (query: this) => void,
	): this {
		const set = (Array.isArray(dialect) ? dialect : [dialect]).map(
			normalizeDialect,
		);
		if (!set.includes(this.#dialect)) cb(this);
		return this;
	}

	/** Prepend a `/* … *​/` SQL comment to the compiled query (Lucid/Knex `comment`). */
	comment(text: string): this {
		if (text.includes("*/")) {
			throw new E_ATLAS_INVALID_COMMENT();
		}
		this.#comments.push(text);
		return this;
	}

	/**
	 * Set a caller-facing statement timeout in milliseconds (Lucid `timeout(ms)`).
	 * The awaiting promise rejects after `ms` on the primary result fetch. With
	 * `{ cancel: true }` a SERVER-side statement timeout is also applied — Postgres
	 * `statement_timeout`, MySQL `MAX_EXECUTION_TIME` (SELECT) — so the server
	 * aborts the query, not just the client. (SQLite has no server timeout; the
	 * client race applies.) Called with no argument it clears the timeout.
	 */
	timeout(ms?: number, options?: { cancel?: boolean }): this {
		// `{ cancel: true }` also applies a SERVER-side statement timeout (Postgres
		// statement_timeout / MySQL MAX_EXECUTION_TIME for SELECT); SQLite has none,
		// so the client race applies there.
		this.#timeoutMs = ms;
		this.#cancelTimeout = options?.cancel === true;
		return this;
	}

	/**
	 * Race `work` against the configured `.timeout(ms)`. Rejects the awaiter after
	 * `ms`; the losing DB promise is swallowed so a post-timeout driver error never
	 * surfaces as an unhandled rejection. No timeout set → returns `work` as-is.
	 */
	#raceTimeout<R>(work: Promise<R>): Promise<R> {
		const ms = this.#timeoutMs;
		if (!ms || ms <= 0) return work;
		let timer: ReturnType<typeof setTimeout> | undefined;
		const guard = new Promise<never>((_, reject) => {
			timer = setTimeout(() => reject(new E_ATLAS_QUERY_TIMEOUT([ms])), ms);
		});
		work.catch(() => {});
		return Promise.race([work, guard]).finally(() => clearTimeout(timer));
	}

	/** The `/* … *​/` prefix for the compiled SQL, or empty when no comments. */
	/** Compile the registered CTEs to the wire shape — shared by SELECT and DML. */
	#compiledCtes(): Array<{
		name: string;
		sql: string;
		params: unknown[];
		recursive: boolean;
		materialized: boolean | null;
		columns: string[];
	}> {
		return this.#ctes.map((c) => {
			const { sql, params } = c.query.#compiledNative();
			return {
				name: c.name,
				sql,
				params,
				recursive: c.recursive ?? false,
				materialized: c.materialized ?? null,
				columns: c.columns ?? [],
			};
		});
	}

	#commentPrefix(): string {
		return this.#comments.length > 0
			? `${this.#comments.map((c) => `/* ${c} */`).join(" ")} `
			: "";
	}

	/**
	 * Cached exec result. Memoizing the promise makes the builder a one-shot
	 * Promise-like: multiple awaits / `Promise.resolve(query)` / `then` probes
	 * by instrumentation libraries / `expect().resolves` / dynamic-import
	 * unwrap — all share the same SQL round-trip. Pre-memoization, any
	 * Promise-like assimilation silently triggered the query a second time.
	 *
	 * Callers that want a fresh query result must `.clone()` the builder.
	 */
	#cachedExec?: Promise<T[]>;

	/** Execute and return all matching entities, with preloaded relations. Fires beforeFetch/afterFetch. */
	exec(): Promise<T[]> {
		this.#cachedExec ??= this.#execWithFetchHooks();
		return this.#cachedExec;
	}

	async #execWithFetchHooks(): Promise<T[]> {
		await fireHooks(this.#entityClass, "beforeFetch", this.wrapExisting());
		const results = await this.#doExec();
		await fireHooks(this.#entityClass, "afterFetch", results);
		return results;
	}

	async #doExec(): Promise<T[]> {
		const { sql, params } = this.#compiledNative();
		const rawRows = await this.#raceTimeout(
			this.#db.query<Record<string, unknown>>(sql, params, this.#meta("exec")),
		);
		// Peel withCount / withAggregate alias columns off the raw row into $extras
		// BEFORE hydration, so the hydrator doesn't try to interpret them as columns.
		const extraKeys = this.#selectSubqueries.map((s) => s.alias);
		const entities = rawRows.map((row) => {
			const picked: Record<string, unknown> = {};
			for (const key of extraKeys) {
				if (key in row) {
					picked[key] = row[key];
					delete row[key];
				}
			}
			const entity = this.#hydrateFn(row);
			for (const [k, v] of Object.entries(picked)) entity.setExtra(k, v);
			// Thread query-level sideloaded context onto each hydrated instance.
			if (this.#sideloaded) entity.$sideloaded = { ...this.#sideloaded };
			return entity;
		});

		// Resolve preloads (eager loading)
		if (this.#preloads.size > 0 && this.#entityClass && entities.length > 0) {
			await this.#resolvePreloads(entities);
		}

		// rowTransformer callbacks run per instance AFTER preloads, before resolve
		// (Lucid), so a transformer can read the eager-loaded relations.
		if (this.#rowTransformers.length > 0) {
			for (const entity of entities) {
				for (const transform of this.#rowTransformers) transform.run(entity);
			}
		}

		return entities;
	}

	/**
	 * Execute and return PLAIN row objects (raw snake_case DB columns), skipping
	 * model hydration, `@column({ consume })`, dirty-tracking and preloads —
	 * AdonisJS Lucid `pojo()`. Fast read path for reports/exports where model
	 * instances aren't needed.
	 */
	pojo<R = Record<string, unknown>>(): PojoQuery<R> {
		const run = async (limitOne: boolean): Promise<R[]> => {
			if (limitOne) this.#limit = 1;
			const { sql, params } = this.#compiledNative();
			return this.#db.query<R>(sql, params);
		};
		return {
			// biome-ignore lint/suspicious/noThenProperty: deliberately thenable, which is what PromiseLike means — the rule exists to catch ACCIDENTAL thenables. `await query.pojo()` is the existing API and must keep working; same justification as ModelQuery.then above.
			then: (onfulfilled, onrejected) =>
				run(false).then(onfulfilled, onrejected),
			first: async () => (await run(true))[0] ?? null,
		};
	}

	/**
	 * Thread arbitrary context onto every instance this query hydrates, exposed as
	 * `entity.$sideloaded` (AdonisJS Lucid `sideload`) — e.g. the current tenant or
	 * user, so hooks/computed can read it. REPLACES the current sideloaded data by
	 * default (Lucid); pass `merge = true` to merge instead. The data also
	 * propagates to preloaded relation queries. Chainable.
	 */
	sideload(values: Record<string, unknown>, merge = false): this {
		this.#sideloaded = merge
			? { ...this.#sideloaded, ...values }
			: { ...values };
		return this;
	}

	/** Resolve preloaded relations via batched subqueries (no N+1). */
	async #resolvePreloads(entities: T[]): Promise<void> {
		if (!this.#entityClass) return;
		const relations = getRelationMetadata(this.#entityClass);

		for (const relationName of this.#preloads.keys()) {
			const relation = relations.find((r) => r.propertyKey === relationName);
			if (!relation) continue;

			const ctx = this.#buildPreloadContext(relation, relationName);
			if (!ctx) continue;

			const allRelated = await this.#resolveOneRelation(
				entities,
				relationName,
				relation.type,
				ctx,
			);
			// Propagate the parent query's sideloaded context onto the preloaded
			// relation instances (Adonis Lucid). The related row's own sideloaded
			// data (if any) wins over the inherited context.
			if (this.#sideloaded) {
				for (const related of allRelated) {
					related.$sideloaded = { ...this.#sideloaded, ...related.$sideloaded };
				}
			}
			await this.#applyNestedPreloads(allRelated, ctx);
			// A preload query is a fetch of the related model: its afterFetch
			// receives the rows once their own preloads are in place, as a root
			// query's does.
			if (ctx.fetched)
				await fireHooks(ctx.relatedClass, "afterFetch", allRelated);
		}
	}

	/** Per-preload constants (related class, table, pk, hydrator, query helper, nested callback). */
	#buildPreloadContext(
		relation: RelationMetadata,
		relationName: string,
	): PreloadContext | null {
		const relatedClass = entityClassFrom(
			relation.target(),
			`Relation '${relationName}'`,
		);
		// Boot the related model's metadata on demand (Lucid parity): a preload
		// must not silently no-op just because the related class hasn't been
		// touched yet elsewhere. ensureEntityMetadata synthesizes @Entity from the
		// static table / naming strategy when the decorator hasn't run.
		const relatedMeta = ensureEntityMetadata(relatedClass);

		// Resolve row keys against declared column metadata, NOT `in entity` —
		// entities using Adonis' `declare field: T` pattern have no own-properties
		// on a freshly constructed instance, so `key in entity` is always false and
		// every column would be silently dropped. Mirrors `BaseRepository.#hydrate`.
		// For m2m the pivot's otherKey references `relatedKey` (default the related
		// PK); the load must filter/index rows by THAT column, not always the PK.
		const relatedPkName =
			(relation.type === "manyToMany"
				? relation.pivot?.relatedKey
				: undefined) ??
			getPrimaryKey(relatedClass) ??
			"id";
		const validColumns = new Set<string>();
		// Reverse map (db column → property) so an explicit `@Column({ columnName })`
		// on the related entity hydrates correctly — mirrors `BaseRepository.#hydrate`.
		const byDbName = new Map<string, string>();
		// Capture the related model's `@Column({ consume })` adapters + its date
		// columns so preloaded rows hydrate identically to a direct query — dates
		// become Chronos DateTime, decimal/etc adapters run. Without this, a
		// preloaded relation left column values raw (Lucid parity bug + a runtime
		// footgun for getters/serializers/hooks). Mirrors BaseRepository.#applyConsume.
		const consumes = new Map<
			string,
			(v: unknown, attribute?: string, model?: unknown) => unknown
		>();
		// The related PK may be multi-word (postId -> post_id) or columnName-mapped;
		// its DB column name is what the WHERE + row indexing must use.
		const relatedPkDb = columnOfProperty(relatedClass, relatedPkName);
		// A preload callback may select the related columns through
		// `columnsForSelect()`. Each aliased value is named by its column again,
		// so the rows are matched to their parents and hydrated like plain ones
		// (Lucid matches on the attributes the aliases hydrate).
		const aliasToColumn = columnAliasesToColumns(relatedClass);
		const unalias = (row: Record<string, unknown>): Record<string, unknown> => {
			const out: Record<string, unknown> = {};
			for (const [key, value] of Object.entries(row)) {
				out[aliasToColumn.get(key) ?? key] = value;
			}
			return out;
		};
		for (const col of getColumnMetadata(relatedClass)) {
			const db = columnNameOf(relatedClass, col);
			validColumns.add(col.propertyKey);
			validColumns.add(db);
			byDbName.set(db, col.propertyKey);
			if (col.consume) consumes.set(col.propertyKey, col.consume);
		}
		validColumns.add(relatedPkName);
		validColumns.add(relatedPkDb);
		const dateCols = getDateColumnConfig(relatedClass);
		const consumeValue = (
			prop: string,
			value: unknown,
			model?: unknown,
		): unknown => {
			const c = consumes.get(prop);
			// Adonis Lucid signature: (value, attribute, model).
			if (c) return c(value, prop, model);
			if (dateCols[prop] && value != null)
				return dateTimeAtlasAdapter.consume(value);
			return value;
		};

		// A repository for the related model so preloaded instances are hydrated with
		// the SAME lifecycle state as a direct query: `$isPersisted`/not-`$isNew`,
		// not-`$isLocal`, a clean dirty snapshot, and a REPO_REF backing
		// refresh()/fresh()/load()/related(). Without this a preloaded relation
		// looked $isNew/$isLocal/$dirty and a later save() over-updated it.
		// The scope travels with it, so the preloaded entities' own load() /
		// related() stay inside it.
		const relatedRepo = new BaseRepository(relatedClass, this.#db, {
			dialect: this.#dialect,
			scope: this.#scope,
		});
		// Propagate the domain-event bus so save()/create() from a preloaded relation
		// still dispatch events (a fresh repo has none by default).
		relatedRepo.onDomainEvents = this.#onDomainEvents;
		const hydrate = (row: Record<string, unknown>): BaseEntity => {
			const entity = new relatedClass();
			for (const [key, value] of Object.entries(row)) {
				const camelKey = snakeToCamel(key);
				const targetKey =
					byDbName.get(key) ??
					(validColumns.has(camelKey)
						? camelKey
						: validColumns.has(key)
							? key
							: null);
				if (targetKey !== null)
					entity.setProp(targetKey, consumeValue(targetKey, value, entity));
			}
			// Freeze the clean snapshot + mark persisted/from-DB, and back-reference
			// the related repo (mirrors BaseRepository.#hydrate).
			entity.markAsPersisted();
			entity.markAsFromDatabase();
			Object.defineProperty(entity, REPO_REF, {
				value: relatedRepo,
				enumerable: false,
				configurable: true,
			});
			return entity;
		};

		const ctx: PreloadContext = {
			fetched: false,
			relation,
			relationName,
			relatedClass,
			relatedTable: relatedMeta.tableName,
			// DB column name (not property) — used as the WHERE column in the related
			// query AND to index the returned DB rows by their PK value.
			relatedPk: relatedPkDb,
			hydrate,
			runInQuery: (table, column, values, owner) =>
				this.#runInQuery(table, column, values, [], owner),
			runRelationQuery: async (column, values) => {
				ctx.fetched = true;
				const rows = await this.#runRelationQuery(
					relatedMeta.tableName,
					relatedClass,
					column,
					values,
					relation,
					this.#preloads.get(relationName),
				);
				return rows.map(unalias);
			},
			nestedCallback: this.#preloads.get(relationName),
		};
		return ctx;
	}

	/** Dispatch to the appropriate relation resolver based on the relation type. */
	async #resolveOneRelation(
		entities: T[],
		relationName: string,
		type: RelationMetadata["type"],
		ctx: PreloadContext,
	): Promise<BaseEntity[]> {
		switch (type) {
			case "hasMany":
				return this.#resolveHasMany(entities, relationName, ctx);
			case "hasOne":
				return this.#resolveHasOne(entities, relationName, ctx);
			case "belongsTo":
				return this.#resolveBelongsTo(entities, relationName, ctx);
			case "manyToMany":
				return this.#resolveManyToMany(entities, relationName, ctx);
			case "hasOneThrough":
			case "hasManyThrough":
				return this.#resolveThrough(
					entities,
					relationName,
					ctx,
					type === "hasOneThrough",
				);
		}
	}

	/**
	 * Two-hop relations (Story 31.2). Walks parent → intermediate → related in
	 * two SELECTs (N+1 would be worse) and groups the final rows by the parent
	 * id discovered through the intermediate join.
	 */
	async #resolveThrough(
		entities: T[],
		relationName: string,
		ctx: PreloadContext,
		single: boolean,
	): Promise<BaseEntity[]> {
		const relation = ctx.relation;
		if (!relation.through) {
			throw new E_ATLAS_INVALID_RELATION([
				`@HasOneThrough/@HasManyThrough '${relationName}' requires a through model`,
			]);
		}
		const throughClass = entityClassFrom(
			relation.through(),
			`The through model of '${relationName}'`,
		);
		const throughMeta = ensureEntityMetadata(throughClass);
		const throughTable = throughMeta.tableName;
		const throughPk = getPrimaryKey(throughClass) ?? "id";
		const parentLocal = relationKeyProperty(
			this.#entityClass,
			relation.localKey ?? getPrimaryKey(this.#entityClass) ?? "id",
		);
		// firstKey indexes the THROUGH rows, secondKey the RELATED rows: both are
		// read off raw rows, so both resolve to their DB column.
		const firstKey = relationKeyColumn(
			throughClass,
			relation.firstKey ??
				defaultRelationForeignKey(relation.type, this.#entityClass),
		);
		const secondKey = relationKeyColumn(
			ctx.relatedClass,
			relation.secondKey ??
				defaultRelationForeignKey(relation.type, throughClass),
		);
		// secondLocal indexes the THROUGH row (`row[secondLocal]`), so it must be a
		// DB column — resolve the through model's key (default: its PK), honouring a
		// multi-word / columnName PK. (parentLocal stays a property: it's read off
		// the parent ENTITY, not a row.)
		const secondLocal = buildColumnResolver(throughClass)(
			relation.secondLocalKey ?? throughPk,
		);

		const parentIds = entities
			.map((e) => e[parentLocal])
			.filter((v) => v != null);
		if (parentIds.length === 0) {
			return assignEmptyRelation(entities, relationName, single);
		}

		// Step 1 — intermediate rows: (throughPk, firstKey)
		const throughRows = await ctx.runInQuery(
			throughTable,
			firstKey,
			parentIds,
			throughClass,
		);
		if (throughRows.length === 0) {
			return assignEmptyRelation(entities, relationName, single);
		}
		// Map secondLocal (= through PK by default) → parentId, throwing on a
		// non-unique key that would silently drop data.
		const throughToParent = buildThroughToParent(
			throughRows,
			secondLocal,
			firstKey,
			{
				relationName,
				throughTable,
				throughClass: throughClass.name,
				throughPk,
			},
		);

		// Step 2 — related rows where secondKey IN (throughPk)
		const throughIds = [...throughToParent.keys()];
		const relRows = await ctx.runRelationQuery(secondKey, throughIds);

		const grouped = new Map<unknown, BaseEntity[]>();
		const allRelated: BaseEntity[] = [];
		for (const row of relRows) {
			const hydrated = ctx.hydrate(row);
			const parentId = throughToParent.get(row[secondKey]);
			if (!grouped.has(parentId)) grouped.set(parentId, []);
			grouped.get(parentId)?.push(hydrated);
			allRelated.push(hydrated);
		}

		for (const entity of entities) {
			const matches = grouped.get(entity[parentLocal]) ?? [];
			entity.setProp(relationName, single ? (matches[0] ?? null) : matches);
		}
		return allRelated;
	}

	async #resolveHasOne(
		entities: T[],
		relationName: string,
		ctx: PreloadContext,
	): Promise<BaseEntity[]> {
		// The rows come back keyed by column, the parents by property: resolve
		// each key to the side it is read from, whichever form it was written in.
		const fk = relationKeyColumn(
			ctx.relatedClass,
			ctx.relation.foreignKey ??
				defaultRelationForeignKey(ctx.relation.type, this.#entityClass),
		);
		const pk = relationKeyProperty(
			this.#entityClass,
			ctx.relation.localKey ?? getPrimaryKey(this.#entityClass) ?? "id",
		);
		const ids = entities.map((e) => e[pk]).filter((v) => v != null);
		if (ids.length === 0) {
			for (const e of entities) e.setProp(relationName, null);
			return [];
		}
		const relRows = await ctx.runRelationQuery(fk, ids);
		// Track how many rows match each parent id. More than one = invariant
		// violation on a `@HasOne` relation — throw instead of silently dropping
		// the extras (which would hide real data integrity bugs).
		const indexed = new Map<unknown, BaseEntity>();
		const counts = new Map<unknown, number>();
		const allRelated: BaseEntity[] = [];
		for (const row of relRows) {
			const key = row[fk];
			const next = (counts.get(key) ?? 0) + 1;
			counts.set(key, next);
			if (next > 1) {
				throw new E_ATLAS_HAS_ONE_MULTIPLE_ROWS([
					this.#entityClass.name,
					relationName,
					next,
					ctx.relatedTable,
					pk,
					String(key),
					fk,
				]);
			}
			const hydrated = ctx.hydrate(row);
			indexed.set(key, hydrated);
			allRelated.push(hydrated);
		}
		for (const entity of entities) {
			entity.setProp(relationName, indexed.get(entity[pk]) ?? null);
		}
		return allRelated;
	}

	async #resolveHasMany(
		entities: T[],
		relationName: string,
		ctx: PreloadContext,
	): Promise<BaseEntity[]> {
		// The rows come back keyed by column, the parents by property: resolve
		// each key to the side it is read from, whichever form it was written in.
		const fk = relationKeyColumn(
			ctx.relatedClass,
			ctx.relation.foreignKey ??
				defaultRelationForeignKey(ctx.relation.type, this.#entityClass),
		);
		const pk = relationKeyProperty(
			this.#entityClass,
			ctx.relation.localKey ?? getPrimaryKey(this.#entityClass) ?? "id",
		);
		const ids = entities.map((e) => e[pk]).filter((v) => v != null);
		if (ids.length === 0) return [];

		const relRows = await ctx.runRelationQuery(fk, ids);
		const grouped = new Map<unknown, BaseEntity[]>();
		const allRelated: BaseEntity[] = [];
		for (const row of relRows) {
			const key = row[fk];
			const hydrated = ctx.hydrate(row);
			if (!grouped.has(key)) grouped.set(key, []);
			grouped.get(key)?.push(hydrated);
			allRelated.push(hydrated);
		}

		for (const entity of entities) {
			entity.setProp(relationName, grouped.get(entity[pk]) ?? []);
		}
		return allRelated;
	}

	async #resolveBelongsTo(
		entities: T[],
		relationName: string,
		ctx: PreloadContext,
	): Promise<BaseEntity[]> {
		// The foreign key sits on the parent entity: read it as a property,
		// whether it was declared as the property or as the column. A declared key
		// is the only one read; without one, `<relation>Id` comes first, then the
		// naming strategy's default.
		const declared = ctx.relation.foreignKey;
		const fk = relationKeyProperty(
			this.#entityClass,
			declared ??
				defaultRelationForeignKey(ctx.relation.type, ctx.relatedClass),
		);
		const fkProp = `${relationName}Id`;
		const fkOf = (e: T): unknown =>
			declared !== undefined ? e[fk] : (e[fkProp] ?? e[fk]);
		const ids = entities.map(fkOf).filter((v) => v != null);
		const uniqueIds = [...new Set(ids)];
		if (uniqueIds.length === 0) return [];

		// The foreign key holds the OWNER key, which is the related primary key
		// only by default: query and index the rows by that column.
		const ownerKey = relationKeyColumn(
			ctx.relatedClass,
			belongsToOwnerKey(ctx.relation, ctx.relatedClass),
		);
		const relRows = await ctx.runRelationQuery(ownerKey, uniqueIds);
		const indexed = new Map<unknown, BaseEntity>();
		const allRelated: BaseEntity[] = [];
		for (const row of relRows) {
			const hydrated = ctx.hydrate(row);
			indexed.set(row[ownerKey], hydrated);
			allRelated.push(hydrated);
		}

		for (const entity of entities) {
			const fkValue = fkOf(entity);
			entity.setProp(relationName, indexed.get(fkValue) ?? null);
		}
		return allRelated;
	}

	async #resolveManyToMany(
		entities: T[],
		relationName: string,
		ctx: PreloadContext,
	): Promise<BaseEntity[]> {
		if (!ctx.relation.pivot) {
			throw new E_ATLAS_INVALID_RELATION([
				`@ManyToMany on ${this.#entityClass.name}.${relationName} requires pivot options`,
			]);
		}
		const pivot = ctx.relation.pivot;
		// Default pivot FK = `<model_snake>_id`, derived from the entity CLASS name
		// (singular by convention), consistent with hasMany/hasOne/belongsTo. Do NOT
		// singularize the plural TABLE name by stripping a trailing `s` — that breaks
		// on `status`/`address`/`campus` (→ `statu_id`). Explicit pivot keys win.
		const foreignKey =
			pivot.foreignKey ??
			defaultRelationForeignKey("manyToMany", this.#entityClass);
		const otherKey =
			pivot.otherKey ??
			defaultRelationForeignKey("manyToMany", ctx.relatedClass);
		// The pivot FK stores `parent[localKey]` (default PK) — attach() writes it,
		// so preload MUST read back with the SAME key, else a custom-localKey m2m
		// writes `user_code = code` but reads `user_code IN (id)` and never matches.
		const pk = relationKeyProperty(
			this.#entityClass,
			ctx.relation.localKey ?? getPrimaryKey(this.#entityClass) ?? "id",
		);

		const ids = entities.map((e) => e[pk]).filter((v) => v != null);
		if (ids.length === 0) return [];

		// Extract PIVOT-table constraints (wherePivot / wherePivotIn) from the
		// preload callback by replaying it on a throwaway builder. The callback
		// also runs (again) inside runRelationQuery against the related table; both
		// runs are pure builder mutations, and pivot constraints are inert there.
		const pivotWheres: Array<{
			column: string;
			operator: string;
			value: unknown;
		}> = [];
		// Query-time pivotColumns([...]) requested in the preload callback (replayed
		// on the scratch builder below) OR directly on this query (related().query()).
		const extraPivotCols: string[] = [...this.#extraPivotColumns];
		if (ctx.nestedCallback) {
			const scratch = new ModelQuery<BaseEntity>(
				ctx.relatedTable,
				this.#db,
				(row) => Object.assign(new ctx.relatedClass(), row),
				ctx.relatedClass,
				buildColumnResolver(ctx.relatedClass),
				false,
				this.#dialect,
				buildValuePreparer(ctx.relatedClass),
			);
			ctx.nestedCallback(scratch);
			extraPivotCols.push(...scratch.pivotColumnRequests);
			// Apply the pivot column adapters' `prepare` to wherePivot values, so a
			// filter like wherePivot('amount', new Money(1)) matches what attach()/
			// sync() stored (they prepare the same extras on write).
			const pivotAdapters = pivot.pivotColumnAdapters ?? {};
			for (const c of scratch.pivotConstraints) {
				const prep = pivotAdapters[c.column]?.prepare;
				// Same guards as the attach()/sync() write path: wrap a throwing
				// adapter with a column-annotated error and reject async adapters,
				// so filter and write agree on the adapter contract.
				const apply = (v: unknown): unknown => {
					if (!prep) return v;
					let out: unknown;
					try {
						// Adonis Lucid signature: (value, attribute, model). wherePivot is
						// a query filter — attribute known, no model instance.
						out = prep(v, c.column, undefined);
					} catch (err) {
						throw wrapAdapterError("prepare", c.column, err);
					}
					assertNotPromise("prepare", c.column, out);
					return out;
				};
				const value = Array.isArray(c.value)
					? c.value.map(apply)
					: apply(c.value);
				pivotWheres.push({ ...c, value });
			}
		}

		// Step 1 — pivot table: find (foreignKey → otherKey) pairs (+ wherePivot)
		const pivotRows = await this.#runInQuery(
			pivot.pivotTable,
			foreignKey,
			ids,
			pivotWheres,
		);
		if (pivotRows.length === 0) {
			for (const entity of entities) entity.setProp(relationName, []);
			return [];
		}
		const otherIds = [
			...new Set(pivotRows.map((r) => r[otherKey]).filter((v) => v != null)),
		];

		// Step 2 — load all related entities in one query
		const relRows = await ctx.runRelationQuery(ctx.relatedPk, otherIds);
		// Declared pivot columns (decorator) + any requested at query time
		// (`pivotColumns([...])`, from the callback or this query), de-duplicated.
		const pivotCols = [
			...new Set([...(pivot.pivotColumns ?? []), ...extraPivotCols]),
		];
		const pivotAdapters = pivot.pivotColumnAdapters ?? {};
		// When pivot extras are projected, each (parent, related) edge gets its OWN
		// hydrated instance so per-edge `$extras.pivot_<col>` values never clobber
		// across parents (Lucid gives distinct pivot-bearing instances). Otherwise a
		// single shared instance per related PK is reused (cheaper, current behaviour).
		const projectPivot = pivotCols.length > 0;
		const rawByRelatedPk = new Map<unknown, Record<string, unknown>>();
		const byRelatedPk = new Map<unknown, BaseEntity>();
		const allRelated: BaseEntity[] = [];
		for (const row of relRows) {
			rawByRelatedPk.set(row[ctx.relatedPk], row);
			if (!projectPivot) {
				const hydrated = ctx.hydrate(row);
				byRelatedPk.set(row[ctx.relatedPk], hydrated);
				allRelated.push(hydrated);
			}
		}

		// Step 3 — group via the pivot, projecting declared pivotColumns into
		// `$extras.pivot_<col>` (running each column's `consume` adapter if any).
		const grouped = new Map<unknown, BaseEntity[]>();
		for (const pivotRow of pivotRows) {
			let related: BaseEntity | undefined;
			if (projectPivot) {
				const raw = rawByRelatedPk.get(pivotRow[otherKey]);
				if (!raw) continue;
				related = ctx.hydrate(raw);
				for (const col of pivotCols) {
					const rawVal = pivotRow[col];
					const adapter = pivotAdapters[col];
					related.setExtra(
						`pivot_${col}`,
						// Adonis Lucid signature: (value, attribute, model).
						adapter?.consume ? adapter.consume(rawVal, col, related) : rawVal,
					);
				}
				allRelated.push(related);
			} else {
				related = byRelatedPk.get(pivotRow[otherKey]);
			}
			if (!related) continue;
			const parentId = pivotRow[foreignKey];
			if (!grouped.has(parentId)) grouped.set(parentId, []);
			grouped.get(parentId)?.push(related);
		}

		for (const entity of entities) {
			entity.setProp(relationName, grouped.get(entity[pk]) ?? []);
		}
		return allRelated;
	}

	/** Recursively resolve preloads declared by the nested callback. */
	async #applyNestedPreloads(
		relatedEntities: BaseEntity[],
		ctx: PreloadContext,
	): Promise<void> {
		if (!ctx.nestedCallback || relatedEntities.length === 0) return;
		const sub = new ModelQuery<BaseEntity>(
			ctx.relatedTable,
			this.#db,
			(r) => ctx.hydrate(r),
			ctx.relatedClass,
			buildColumnResolver(ctx.relatedClass),
			hasSoftDeletes(ctx.relatedClass),
			this.#dialect,
			buildValuePreparer(ctx.relatedClass),
			undefined,
			this.#scope,
		);
		ctx.nestedCallback(sub);
		if (sub.#preloads.size > 0) {
			await sub.#resolvePreloads(relatedEntities);
		}
	}

	/** Compile + execute a `SELECT * FROM <table> WHERE <column> IN (...)` via the Rust compiler. */
	async #runInQuery(
		table: string,
		column: string,
		values: unknown[],
		extraWheres: ReadonlyArray<{
			column: string;
			operator: string;
			value: unknown;
			type?: "and" | "or";
		}> = [],
		/** The model of `table`, for the scope; none for a pivot table. */
		owner?: new () => BaseEntity,
	): Promise<Record<string, unknown>[]> {
		const wheres: WhereClause[] = [
			{ column, operator: "IN", value: values, type: "and" },
		];
		// The caller's filters go in a parenthesised group, never flat beside the
		// `IN`. Flat, an `orWherePivot` would read as
		// `WHERE fk IN (parents) OR active = 1` and hand back rows belonging to
		// other parents; grouped, it is `WHERE fk IN (parents) AND (… OR …)`.
		// With every filter ANDed the two forms are equivalent, so this changes
		// no existing query.
		if (extraWheres.length > 0) {
			wheres.push({
				kind: "group",
				type: "and",
				conditions: extraWheres.map((w) => ({
					column: w.column,
					operator: w.operator,
					value: w.value,
					type: w.type ?? "and",
				})),
			});
		}
		// The pivot / intermediate rows are scoped too: a scoped repository must
		// not reach the related rows through a link it cannot see.
		const scoped = this.#scopeOn(
			table,
			owner ?? BaseEntity,
			owner ? buildColumnResolver(owner) : (c) => c,
			owner ? buildValuePreparer(owner) : (_c, v) => v,
		);
		if (scoped.length > 0)
			wheres.push({ type: "and", kind: "group", conditions: scoped });
		const spec = {
			kind: "select",
			table,
			select: ["*"],
			selectSubqueries: [],
			wheres,
			orderBy: [],
			groupBy: [],
			having: [],
			limit: null,
			offset: null,
			distinct: false,
			ctes: [],
			unions: [],
			joins: [],
			lockMode: null,
		};
		const compiled = compileStatementNative(spec, this.#dialect);
		return this.#db.query<Record<string, unknown>>(
			onlyStatement(compiled),
			compiled.params,
		);
	}

	/**
	 * Run a relation preload against the related table, applying the relation's
	 * declared `onQuery` constraint (Story 31.4) AND the user-supplied preload
	 * callback (e.g. `preload('posts', q => q.where('published', true))`) —
	 * which, prior to this helper, was silently dropped for the primary-level
	 * row set and only applied on nested preloads.
	 *
	 * Returns raw rows (snake_case keys) so existing resolvers can continue to
	 * index/group by FK without a hydration round-trip. Nested preloads declared
	 * inside the callback are re-collected later by `#applyNestedPreloads`.
	 */
	async #runRelationQuery(
		relatedTable: string,
		relatedClass: new () => BaseEntity,
		column: string,
		values: unknown[],
		relation: RelationMetadata,
		userCallback: PreloadCallback | undefined,
	): Promise<Record<string, unknown>[]> {
		const sub = new ModelQuery<BaseEntity>(
			relatedTable,
			this.#db,
			(row) => Object.assign(new relatedClass(), row),
			relatedClass,
			// Resolve columns + prepare values against the RELATED model so a preload
			// constraint (onQuery / callback) targeting a columnName-mapped or date
			// column compiles/binds like a direct query on that model.
			buildColumnResolver(relatedClass),
			// Propagate the RELATED entity's soft-delete flag — hardcoding
			// false here meant `preload('posts')` returned soft-deleted
			// posts even when Post is @SoftDeletes (a data leak). The
			// related query now applies its own `deleted_at IS NULL` filter,
			// matching a direct query on that entity. (with-trashed on the
			// related set, if ever needed, would be opted-in via the
			// preload callback.)
			hasSoftDeletes(relatedClass),
			this.#dialect,
			buildValuePreparer(relatedClass),
			undefined,
			this.#scope,
		);
		// The parent keys are the relation's own constraint: the callback's
		// clauses are ANDed with it as one group, never beside it.
		sub.constrain((q) => q.whereIn(column, values));
		if (relation.onQuery) relation.onQuery(sub);
		if (userCallback) userCallback(sub);
		// The related model's beforeFetch runs on its preload query, after the
		// caller's constraints, like on any query of that model — so a filter a
		// hook adds (tenant, visibility) reaches the preloaded rows. With a
		// groupLimit the hook constrains the ranked inner query, not the wrapper,
		// so the limit counts only rows the hook lets through.
		await fireHooks(relatedClass, "beforeFetch", sub.wrapExisting());
		// Top-N per parent (Lucid groupLimit) → a ROW_NUMBER() window over the fk.
		if (sub.#groupLimit != null) {
			return this.#runGroupLimited(sub, column, sub.#groupLimit);
		}
		const { sql, params } = sub.#compiledNative();
		return this.#db.query<Record<string, unknown>>(sql, params);
	}

	/**
	 * Run a has-many preload query capped to `n` rows PER PARENT (Lucid
	 * `groupLimit`). Wraps the inner query with a `ROW_NUMBER() OVER (PARTITION BY
	 * <fk> ORDER BY <groupOrderBy | pk>)` window, then keeps `rn <= n`. Supported on
	 * Postgres, MySQL 8+, and SQLite 3.25+ (all have window functions).
	 */
	async #runGroupLimited(
		sub: ModelQuery<BaseEntity>,
		fkColumn: string,
		n: number,
	): Promise<Record<string, unknown>[]> {
		const quoteSeg = (name: string): string => {
			const qc = this.#dialect === "mysql" ? "`" : '"';
			return name
				.split(".")
				.map((s) => {
					if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(s)) {
						throw new E_UNSAFE_IDENTIFIER([
							`groupLimit: unsafe identifier '${name}'`,
						]);
					}
					return `${qc}${s}${qc}`;
				})
				.join(".");
		};
		const orderCol = sub.#groupOrderBy
			? sub.#resolveColumn(sub.#groupOrderBy.column)
			: (getPrimaryKey(sub.#entityClass) ?? "id");
		const dir = sub.#groupOrderBy?.direction === "desc" ? "DESC" : "ASC";
		// The window column is a helper, not a projection the caller asked for, so
		// it must not be what takes the query off the `*` fallback. Upstream names
		// the star explicitly here for the same reason
		// (`if (!this.getSelectedColumns()) this.select('*')`, has_many query
		// builder) — otherwise the row set comes back as the counter alone.
		if (sub.#select.length === 0 && sub.#selectRaw.length === 0)
			sub.#select = ["*"];
		sub.#selectRaw.push({
			sql: `ROW_NUMBER() OVER (PARTITION BY ${quoteSeg(fkColumn)} ORDER BY ${quoteSeg(orderCol)} ${dir}) AS __atlas_rn`,
			params: [],
		});
		const inner = sub.#compiledNative();
		const ph =
			this.#dialect === "postgres" ? `$${inner.params.length + 1}` : "?";
		const outerSql = `SELECT * FROM (${inner.sql}) AS __atlas_grp WHERE __atlas_rn <= ${ph}`;
		const rows = await this.#db.query<Record<string, unknown>>(outerSql, [
			...inner.params,
			n,
		]);
		// Strip the window helper column so it doesn't leak into hydration.
		for (const row of rows) delete row.__atlas_rn;
		return rows;
	}

	/**
	 * Build a correlated subquery over a relation. Returns `SubqueryProjection`
	 * used by withCount / withAggregate. Default select is `COUNT(*)` for `'count'`
	 * mode; `'aggregate'` mode requires the callback to set the select itself via
	 * `.sum()` / `.avg()` / `.min()` / `.max()` / `.count()`.
	 */
	#buildRelationSubquery(
		relationName: string,
		callback: ((q: ModelQuery<BaseEntity>) => void) | undefined,
		mode: "count" | "aggregate",
		defaultAlias: string,
	): SubqueryProjection {
		const sub = this.#makeRelationSub(relationName);
		if (mode === "count") sub.selectAggregate("count", "*");
		if (callback) callback(sub);
		// Either way of setting the aggregate counts. `selectAggregate` writes
		// the plain select; the eight `Aggregate` methods project into the raw
		// selects, and the documented `q.sum('views').as('total')` goes through
		// those — it used to be rejected here, so the example this class carries
		// never worked.
		// `#select` is empty until something names a column, so "the callback set
		// one" is simply a non-empty list — no longer "not the star".
		const setsItsOwnAggregate =
			sub.#select.length === 1 || sub.#selectRaw.length === 1;
		if (mode === "aggregate" && !setsItsOwnAggregate) {
			throw new E_ATLAS_INVALID_AGGREGATE([relationName]);
		}
		const alias = sub.#subqueryAlias ?? defaultAlias;
		return { alias, subquery: sub.#buildSpec() };
	}

	/**
	 * Shared helper for whereHas + withCount + withAggregate: build a sub ModelQuery
	 * on the related table with the correlated join predicate already injected.
	 */
	#makeRelationSub(relationName: string): ModelQuery<BaseEntity> {
		const relations = getRelationMetadata(this.#entityClass);
		const relation = relations.find((r) => r.propertyKey === relationName);
		if (!relation) {
			throw new E_UNDEFINED_RELATIONSHIP([
				relationName,
				this.#entityClass.name,
			]);
		}
		const relatedClass = entityClassFrom(
			relation.target(),
			`Relation '${relationName}'`,
		);
		const relatedMeta = ensureEntityMetadata(relatedClass);
		const relatedTable = relatedMeta.tableName;
		const parentPk = getPrimaryKey(this.#entityClass) ?? "id";
		const parentTable = this.#tableName;
		// Strict single-segment identifier quote. This builds a RAW correlated
		// subquery fragment (no bind params for identifiers), so every segment must
		// be validated — a table/key from relation metadata carrying a quote/backtick
		// would otherwise emit invalid or injectable SQL. Same policy as
		// BaseRepository's lazy m2m path.
		const q = (name: string): string => {
			if (!/^[A-Za-z0-9_]+$/.test(name)) {
				throw new E_UNSAFE_IDENTIFIER([
					`Unsafe identifier in relation metadata: '${name}'`,
				]);
			}
			return this.#dialect === "mysql" ? `\`${name}\`` : `"${name}"`;
		};
		// Table identifiers may be schema-qualified (`schema.table`) — quote each
		// dotted segment on its own (`"schema"."table"`), else a Postgres pivot like
		// `public.users_roles` gets wrapped as ONE identifier and silently targets a
		// table literally named with a dot. Each segment still passes the strict
		// guard above. Columns stay single-segment via `q`.
		const qTable = (name: string): string => name.split(".").map(q).join(".");

		const sub = new ModelQuery<BaseEntity>(
			relatedTable,
			this.#db,
			(row) => Object.assign(new relatedClass(), row),
			relatedClass,
			// whereHas/withCount constraints run against the RELATED model — resolve
			// its columns (columnName/multi-word) and prepare its values like a direct query.
			buildColumnResolver(relatedClass),
			// A `@SoftDeletes` related model leaves its trashed rows out here as in
			// a preload or a direct query: `whereHas('posts')` does not match a
			// parent by a deleted post, `withCount('posts')` does not count one.
			hasSoftDeletes(relatedClass),
			this.#dialect,
			buildValuePreparer(relatedClass),
			undefined,
			this.#scope,
		);

		// Every relation key may be written as the property or as the column;
		// resolve each to its DB column via the model that owns it, so a multi-word
		// or `@Column({ columnName })` key produces valid SQL. Pivot keys
		// (`foreignKey`/`otherKey` of a many-to-many) name columns of a table no
		// model describes, and are used as written.
		const resolveParent = buildColumnResolver(this.#entityClass);
		switch (relation.type) {
			case "hasOne":
			case "hasMany": {
				// Honour custom foreignKey/localKey exactly like the eager loader —
				// hard-coding them here produced silently-wrong whereHas/withCount SQL.
				const fk = relationKeyColumn(
					relatedClass,
					relation.foreignKey ??
						defaultRelationForeignKey(relation.type, this.#entityClass),
				);
				const localKey = resolveParent(relation.localKey ?? parentPk);
				sub.#constrainRaw(
					`${qTable(relatedTable)}.${q(fk)} = ${qTable(parentTable)}.${q(localKey)}`,
				);
				break;
			}
			case "belongsTo": {
				const fk = resolveParent(
					relation.foreignKey ??
						defaultRelationForeignKey(relation.type, relatedClass),
				);
				const ownerKey = relationKeyColumn(
					relatedClass,
					belongsToOwnerKey(relation, relatedClass),
				);
				sub.#constrainRaw(
					`${qTable(relatedTable)}.${q(ownerKey)} = ${qTable(parentTable)}.${q(fk)}`,
				);
				break;
			}
			case "manyToMany": {
				if (!relation.pivot) {
					throw new E_ATLAS_INVALID_RELATION([
						`@ManyToMany on ${this.#entityClass.name}.${relationName} requires pivot options`,
					]);
				}
				const pivot = relation.pivot;
				// Default pivot FK from the CLASS name (singular), not the plural table
				// name stripped of a trailing `s` — see the eager loader above.
				const foreignKey =
					pivot.foreignKey ??
					defaultRelationForeignKey("manyToMany", this.#entityClass);
				const otherKey =
					pivot.otherKey ??
					defaultRelationForeignKey("manyToMany", relatedClass);
				const relatedPkProp = getPrimaryKey(relatedClass) ?? "id";
				const relatedPk = columnOfProperty(relatedClass, relatedPkProp);
				const localKey = resolveParent(relation.localKey ?? parentPk);
				const correlation = `${qTable(pivot.pivotTable)}.${q(foreignKey)} = ${qTable(parentTable)}.${q(localKey)}`;
				if (this.#scope) {
					// Scoped: the pivot lookup is a query of its own, so the scope
					// reaches the pivot rows as well as the related ones.
					sub.#constraints.push({
						type: "and",
						kind: "inSub",
						negated: false,
						column: `${relatedTable}.${relatedPk}`,
						subquery: this.#scopedIntermediate(
							pivot.pivotTable,
							undefined,
							otherKey,
							{ sql: correlation, bindings: [] },
						).#buildSpec(),
					});
					break;
				}
				sub.#constrainRaw(
					`${qTable(relatedTable)}.${q(relatedPk)} IN ` +
						`(SELECT ${q(otherKey)} FROM ${qTable(pivot.pivotTable)} ` +
						`WHERE ${correlation})`,
				);
				break;
			}
			case "hasOneThrough":
			case "hasManyThrough": {
				// Two-hop correlated EXISTS: parent → through → related. Mirrors the
				// eager loader's key resolution (`#resolveThrough`) exactly so
				// whereHas/withCount agree with what preload() would return.
				if (!relation.through) {
					throw new E_ATLAS_INVALID_RELATION([
						`@HasOneThrough/@HasManyThrough '${relationName}' requires a through model`,
					]);
				}
				const throughClass = entityClassFrom(
					relation.through(),
					`The through model of '${relationName}'`,
				);
				const throughMeta = ensureEntityMetadata(throughClass);
				const throughTable = throughMeta.tableName;
				const throughPk = getPrimaryKey(throughClass) ?? "id";
				const parentLocal = resolveParent(relation.localKey ?? parentPk);
				const firstKey = relationKeyColumn(
					throughClass,
					relation.firstKey ??
						defaultRelationForeignKey(relation.type, this.#entityClass),
				);
				const secondKey = relationKeyColumn(
					relatedClass,
					relation.secondKey ??
						defaultRelationForeignKey(relation.type, throughClass),
				);
				const secondLocal = buildColumnResolver(throughClass)(
					relation.secondLocalKey ?? throughPk,
				);
				const correlation = `${qTable(throughTable)}.${q(firstKey)} = ${qTable(parentTable)}.${q(parentLocal)}`;
				if (this.#scope) {
					sub.#constraints.push({
						type: "and",
						kind: "inSub",
						negated: false,
						column: `${relatedTable}.${secondKey}`,
						subquery: this.#scopedIntermediate(
							throughTable,
							throughClass,
							secondLocal,
							{ sql: correlation, bindings: [] },
						).#buildSpec(),
					});
					break;
				}
				sub.#constrainRaw(
					`${qTable(relatedTable)}.${q(secondKey)} IN ` +
						`(SELECT ${q(secondLocal)} FROM ${qTable(throughTable)} ` +
						`WHERE ${correlation})`,
				);
				break;
			}
		}
		return sub;
	}

	/**
	 * Resolve a relation to its table + correlated join predicate and return an
	 * `ExistsWhere` clause. Used by whereHas / has / doesntHave / whereDoesntHave.
	 *
	 * The join predicate is injected as a `whereRaw` on the sub-query so the Rust
	 * compiler handles identifier quoting uniformly. ManyToMany uses a pivot
	 * subquery (`EXISTS (SELECT FROM related WHERE id IN (SELECT other_key FROM pivot WHERE foreign_key = parent.id))`).
	 *
	 * Count threshold form (`has('comments', '>', 2)`) adds a HAVING COUNT(*)
	 * without GROUP BY — SQL treats the whole sub-result as one group, so
	 * COUNT(*) against the correlated rows returns the right number.
	 */
	// === Story 29.4 — joins ===========================================================================

	/** `INNER JOIN` — alias of {@link innerJoin} (Lucid/Knex `join`). */
	join(table: string, left: string, right: string): this;
	join(table: string, left: string, operator: string, right: string): this;
	join(table: string, build: (j: JoinBuilder) => void): this;
	join(
		table: string,
		leftOrBuild: string | ((j: JoinBuilder) => void),
		operatorOrRight?: string,
		right?: string,
	): this {
		return this.#pushJoin("INNER", table, leftOrBuild, operatorOrRight, right);
	}

	/** `INNER JOIN <table> ON <left> [op] <right>` or a callback `ON` builder. */
	innerJoin(table: string, left: string, right: string): this;
	innerJoin(table: string, left: string, operator: string, right: string): this;
	innerJoin(table: string, build: (j: JoinBuilder) => void): this;
	innerJoin(
		table: string,
		leftOrBuild: string | ((j: JoinBuilder) => void),
		operatorOrRight?: string,
		right?: string,
	): this {
		return this.#pushJoin("INNER", table, leftOrBuild, operatorOrRight, right);
	}

	leftJoin(table: string, left: string, right: string): this;
	leftJoin(table: string, left: string, operator: string, right: string): this;
	leftJoin(table: string, build: (j: JoinBuilder) => void): this;
	leftJoin(
		table: string,
		leftOrBuild: string | ((j: JoinBuilder) => void),
		operatorOrRight?: string,
		right?: string,
	): this {
		return this.#pushJoin("LEFT", table, leftOrBuild, operatorOrRight, right);
	}

	/** `LEFT OUTER JOIN` — alias of {@link leftJoin} (Lucid/Knex `leftOuterJoin`). */
	leftOuterJoin(table: string, left: string, right: string): this;
	leftOuterJoin(
		table: string,
		left: string,
		operator: string,
		right: string,
	): this;
	leftOuterJoin(table: string, build: (j: JoinBuilder) => void): this;
	leftOuterJoin(
		table: string,
		leftOrBuild: string | ((j: JoinBuilder) => void),
		operatorOrRight?: string,
		right?: string,
	): this {
		return this.#pushJoin("LEFT", table, leftOrBuild, operatorOrRight, right);
	}

	rightJoin(table: string, left: string, right: string): this;
	rightJoin(table: string, left: string, operator: string, right: string): this;
	rightJoin(table: string, build: (j: JoinBuilder) => void): this;
	rightJoin(
		table: string,
		leftOrBuild: string | ((j: JoinBuilder) => void),
		operatorOrRight?: string,
		right?: string,
	): this {
		return this.#pushJoin("RIGHT", table, leftOrBuild, operatorOrRight, right);
	}

	/** `RIGHT OUTER JOIN` — alias of {@link rightJoin} (Lucid/Knex `rightOuterJoin`). */
	rightOuterJoin(table: string, left: string, right: string): this;
	rightOuterJoin(
		table: string,
		left: string,
		operator: string,
		right: string,
	): this;
	rightOuterJoin(table: string, build: (j: JoinBuilder) => void): this;
	rightOuterJoin(
		table: string,
		leftOrBuild: string | ((j: JoinBuilder) => void),
		operatorOrRight?: string,
		right?: string,
	): this {
		return this.#pushJoin("RIGHT", table, leftOrBuild, operatorOrRight, right);
	}

	/** `FULL OUTER JOIN` (Lucid/Knex `fullOuterJoin`; Postgres — MySQL/SQLite lack it). */
	fullOuterJoin(table: string, left: string, right: string): this;
	fullOuterJoin(
		table: string,
		left: string,
		operator: string,
		right: string,
	): this;
	fullOuterJoin(table: string, build: (j: JoinBuilder) => void): this;
	fullOuterJoin(
		table: string,
		leftOrBuild: string | ((j: JoinBuilder) => void),
		operatorOrRight?: string,
		right?: string,
	): this {
		return this.#pushJoin(
			"FULL OUTER",
			table,
			leftOrBuild,
			operatorOrRight,
			right,
		);
	}

	crossJoin(table: string): this {
		const tq = this.#quoteCol(table);
		this.#joins.push({ sql: `CROSS JOIN ${tq}`, params: [] });
		return this;
	}

	/**
	 * **⚠ UNSAFE** — append a raw JOIN fragment verbatim. No identifier quoting,
	 * no operator validation. Caller is fully responsible for safety.
	 *
	 * Prefer `joinOn()` for the common two-column equi-join case where Atlas
	 * can quote the identifiers for you. Reach for `joinRaw` only when you
	 * need a dialect-specific construct (`LATERAL`, `USING`, index hints…).
	 *
	 *     query.joinRaw('LEFT JOIN LATERAL (SELECT ... FROM ...) t ON true')
	 *
	 * **Strict mode**: throws when `setAtlasStrictMode(true)` is active.
	 * Use `joinOn()` or the callback form of `innerJoin`/`leftJoin`/`rightJoin`
	 * instead.
	 *
	 * @unsafe Raw SQL fragment — never concatenate user input into `fragment`.
	 */
	joinRaw(fragment: string, bindings: readonly unknown[] = []): this {
		if (isAtlasStrictMode() && !isInternalBypass()) {
			throw new E_STRICT_MODE(
				"joinRaw() is disabled in Atlas strict mode. " +
					"Use joinOn() or the callback form of innerJoin/leftJoin/rightJoin instead.",
			);
		}
		this.#joins.push({ sql: fragment, params: [...bindings] });
		return this;
	}

	/**
	 * **SAFE** helper that builds an `INNER JOIN <table> ON <left> = <right>`
	 * with dialect-correct identifier quoting on both sides. Thin sugar over
	 * `innerJoin(table, left, right)` for symmetry with `whereExpr` — both
	 * are the "don't reach for *Raw" entry points.
	 *
	 *     query.joinOn('users', 'users.id', 'orders.user_id')
	 *
	 * Use the callback form of `innerJoin` / `leftJoin` / `rightJoin` when
	 * you need multiple join conditions.
	 */
	joinOn(table: string, left: string, right: string): this {
		return this.innerJoin(table, left, right);
	}

	// === Story 29.5 — aggregates / exists / pluck =====================================================

	/**
	 * SELECT DISTINCT (Lucid/Knex `distinct`). With columns, those replace the
	 * projection too — `distinct('a', 'b')` ≈ `SELECT DISTINCT a, b`.
	 */
	distinct(...columns: string[]): this {
		this.#distinct = true;
		if (columns.length > 0) {
			this.#select = columns.map((c) => this.#resolveSelect(c));
		}
		return this;
	}

	/**
	 * `SELECT DISTINCT ON (cols) …` — keep the first row per distinct set of
	 * `columns` (Lucid/Knex `distinctOn`). Takes precedence over
	 * {@link distinct}.
	 *
	 * Postgres-only, and the compiler refuses it elsewhere: MySQL and SQLite
	 * would parse `DISTINCT (a, b)` as a plain DISTINCT over a row value and
	 * return a *different* result set rather than fail — a silent wrong answer
	 * is worse than an error.
	 *
	 * Postgres also requires the leading `ORDER BY` terms to match `columns`;
	 * that is left to the database to enforce.
	 */
	distinctOn(...columns: string[]): this {
		for (const c of columns) this.#distinctOn.push(this.#resolveColumn(c));
		return this;
	}

	/** COUNT(DISTINCT …) — see {@link count} for the shape all eight share. */
	countDistinct(columns: AggregateColumns, alias?: string): this;
	countDistinct(columns: AggregateColumnsMap): this;
	countDistinct(
		columns: AggregateColumns | AggregateColumnsMap,
		alias?: string,
	): this {
		return this.#projectAggregate("COUNT", columns, alias, true);
	}

	/** SUM(DISTINCT …) — see {@link count} for the shape all eight share. */
	sumDistinct(columns: AggregateColumns, alias?: string): this;
	sumDistinct(columns: AggregateColumnsMap): this;
	sumDistinct(
		columns: AggregateColumns | AggregateColumnsMap,
		alias?: string,
	): this {
		return this.#projectAggregate("SUM", columns, alias, true);
	}

	/** AVG(DISTINCT …) — see {@link count} for the shape all eight share. */
	avgDistinct(columns: AggregateColumns, alias?: string): this;
	avgDistinct(columns: AggregateColumnsMap): this;
	avgDistinct(
		columns: AggregateColumns | AggregateColumnsMap,
		alias?: string,
	): this {
		return this.#projectAggregate("AVG", columns, alias, true);
	}

	/**
	 * `SELECT 1 FROM ... LIMIT 1` — returns boolean. It answers `first() !==
	 * null`, so it fires `beforeFind` on its query as `first()` does: a filter
	 * a hook adds (a tenant, a visibility rule) holds for it too. No after
	 * hook: nothing is hydrated.
	 */
	async exists(): Promise<boolean> {
		const clone = this.clone();
		await fireHooks(this.#entityClass, "beforeFind", clone.wrapExisting());
		// The literal `1` is SQL, not a column: as a plain select it was quoted
		// into the identifier `"1"`, which only SQLite reads as a string.
		clone.#select = [];
		clone.#selectRaw = [{ sql: "1", params: [] }, ...clone.#selectRaw];
		clone.#limit = 1;
		const { sql, params } = clone.#compiledNative();
		const rows = await this.#db.query<Record<string, unknown>>(
			sql,
			params,
			this.#meta("exists"),
		);
		return rows.length > 0;
	}

	async doesntExist(): Promise<boolean> {
		return !(await this.exists());
	}

	/**
	 * Flat column projection (Knex `pluck`, which Lucid inherits). Rejects
	 * object/relation columns.
	 *
	 * Generic like Knex's, so a caller who knows the column type does not have
	 * to cast the whole array at the call site.
	 */
	async pluck<V = unknown>(column: string): Promise<V[]> {
		const col = this.#resolveColumn(column);
		const clone = this.clone();
		clone.#select = [col];
		const { sql, params } = clone.#compiledNative();
		const rows = await this.#db.query<Record<string, unknown>>(sql, params);
		return rows.map((row) => {
			const v = row[col];
			if (!isPluckedValue<V>(v)) {
				throw new E_ATLAS_INVALID_PLUCK([column]);
			}
			return v;
		});
	}

	// === Story 29.8 — scopes ===========================================================================

	/** Apply scopes declared on the entity class via `static scopes = {...}`. */
	apply(
		callback: (
			scopes: Record<string, (...args: unknown[]) => ModelQuery<T>>,
		) => void,
	): this {
		const scopes: unknown = Reflect.get(this.#entityClass, "scopes");
		if (!isRecordOf(scopes))
			throw new E_ATLAS_UNKNOWN_SCOPE([
				`${this.#entityClass.name} declares no static scopes`,
			]);
		const proxy: Record<string, (...args: unknown[]) => ModelQuery<T>> = {};
		for (const [name, fn] of Object.entries(scopes)) {
			if (typeof fn !== "function") continue;
			proxy[name] = (...args: unknown[]) => {
				fn(this, ...args);
				return this;
			};
		}
		const wrapper = new Proxy(proxy, {
			get: (target, prop: string) => {
				if (prop in target) return target[prop];
				throw new E_ATLAS_UNKNOWN_SCOPE([
					`Unknown scope '${String(prop)}' on ${this.#entityClass.name}`,
				]);
			},
		});
		callback(wrapper);
		return this;
	}

	/** Alias for `apply` — Lucid compatibility. */
	withScopes(
		callback: (
			scopes: Record<string, (...args: unknown[]) => ModelQuery<T>>,
		) => void,
	): this {
		return this.apply(callback);
	}

	// === Story 29.9 — if / unless ======================================================================

	if<V>(
		condition: V | undefined | null | false,
		ifFn: (q: this, value: V) => void,
		elseFn?: (q: this) => void,
	): this {
		if (condition) ifFn(this, condition);
		else if (elseFn) elseFn(this);
		return this;
	}

	unless<V>(
		condition: V | undefined | null | false,
		fn: (q: this) => void,
		elseFn?: (q: this) => void,
	): this {
		if (!condition) fn(this);
		else if (elseFn) elseFn(this);
		return this;
	}

	// ─── Clearing clauses (Lucid/Knex `clear*`) ───────────────
	// Lucid's model builder inherits these from the chainable base, and its own
	// `paginate()` is written in terms of them. They were missing here, so the
	// count clone had to reach into private fields — the kind of asymmetry
	// between the two builders that let the `*` fallback drift apart.

	/** Drop every selected column — plain, raw and relation subqueries — back to `*`. */
	clearSelect(): this {
		this.#select = [];
		this.#selectRaw = [];
		this.#selectSubqueries = [];
		return this;
	}

	/**
	 * Drop every WHERE the caller wrote, including the raw and grouped ones. A
	 * relation's own key, the scope and the soft-delete filter stay.
	 */
	clearWhere(): this {
		this.#wheres = [];
		this.#wrapped = [];
		return this;
	}

	/**
	 * Close the WHERE clauses chained so far into their own group: whatever is
	 * chained next is ANDed with them, each side in its own parentheses, so an
	 * `orWhere()` on one side cannot reach the other.
	 *
	 * NAMED DEVIATION — the read hooks (`beforeFind`, `beforeFetch`,
	 * `beforePaginate`) receive the query wrapped this way; upstream hands them
	 * the clauses as chained, so a filter a hook adds (a tenant, a soft delete)
	 * guards only the last `OR` branch of the caller's.
	 */
	wrapExisting(): this {
		if (this.#wheres.length > 0) {
			this.#wrapped.push(this.#wheres);
			this.#wheres = [];
		}
		return this;
	}

	/** The caller's clauses, the groups {@link wrapExisting} closed each in parentheses. */
	#callerWheres(): WhereClause[] {
		if (this.#wrapped.length === 0) return this.#wheres;
		const groups =
			this.#wheres.length > 0
				? [...this.#wrapped, this.#wheres]
				: this.#wrapped;
		return groups.map(
			(conditions): WhereClause => ({ type: "and", kind: "group", conditions }),
		);
	}

	/** Drop every ORDER BY. */
	clearOrder(): this {
		this.#orderBys = [];
		return this;
	}

	/** Drop every HAVING. */
	clearHaving(): this {
		this.#having = [];
		return this;
	}

	/** Drop the LIMIT. */
	clearLimit(): this {
		this.#limit = undefined;
		return this;
	}

	/** Drop the OFFSET. */
	clearOffset(): this {
		this.#offset = undefined;
		return this;
	}

	// === Story 29.10 — pagination =====================================================================

	/**
	 * Offset-based paginator. `pageName` is the query-string key the page URLs
	 * carry the page number in (Lucid parity), `page` by default.
	 */
	async paginate(
		page: number,
		perPage = 20,
		pageName = "page",
	): Promise<Paginator<T>> {
		const { page: p, perPage: pp } = normalizePage(page, perPage);
		// Adonis Lucid hook order:
		//   beforePaginate([countQuery, query]) → beforeFetch(query)
		//     → (count + data queries) → afterPaginate(paginator) → afterFetch(rows)
		// The COUNT and data builders are separate clones so a beforePaginate hook
		// can constrain BOTH (keeping totals in sync), exactly as documented.
		const countQ = this.clone();
		const dataQ = this.clone();
		await fireHooks(this.#entityClass, "beforePaginate", [
			countQ.wrapExisting(),
			dataQ.wrapExisting(),
		]);
		// beforeFetch fires on the main (data) query before either query runs.
		await fireHooks(this.#entityClass, "beforeFetch", dataQ.wrapExisting());
		// COUNT(*) — strip pagination/order noise from the count clone.
		countQ.clearLimit().clearOffset().clearOrder();
		let cSql: string;
		let cParams: unknown[];
		if (countQ.#groupBy.length > 0) {
			// A flat `SELECT COUNT(*) … GROUP BY x` returns one row PER GROUP (each the
			// group's own size), so `rows[0].count` would be the first group's size, not
			// the number of pages. Lucid counts via a subquery: wrap the grouped query
			// (select + groupBy + having preserved) and count its rows = group count.
			const inner = countQ.#compiledNative();
			cSql = `SELECT COUNT(*) AS count FROM (${inner.sql}) AS __paginate_count`;
			cParams = inner.params;
		} else {
			// Upstream's count clone is `.clearSelect().count('* as total')`: it
			// drops EVERY projection, not just the plain columns. Left in place, a
			// `selectRaw()` or a `withCount()` subquery rides along as
			// `SELECT COUNT(*) AS count, <fragment>` — ungrouped, so Postgres
			// rejects it and MySQL answers a wrong total.
			countQ.clearSelect();
			countQ.#select = ["COUNT(*) AS count"];
			const flat = countQ.#compiledNative();
			cSql = flat.sql;
			cParams = flat.params;
		}
		const cRows = await this.#db.query<Record<string, unknown>>(
			cSql,
			cParams,
			this.#meta("paginate"),
		);
		const total = Number(cRows[0]?.count ?? 0);

		dataQ.#limit = pp;
		dataQ.#offset = (p - 1) * pp;
		// `#doExec` runs the raw fetch + preloads. beforeFetch already fired above;
		// afterFetch fires AFTER afterPaginate (Lucid order), so #doExec must not
		// fire either itself — hence #doExec, not exec().
		const items = await dataQ.#doExec();
		const metaKeys = this.#entityClass
			? getNamingStrategy(this.#entityClass).paginationMetaKeys?.()
			: undefined;
		const paginator = new Paginator<T>(
			items,
			{ total, perPage: pp, currentPage: p, pageName },
			metaKeys,
		);
		// Lucid: afterPaginate(paginator) then afterFetch(rows).
		await fireHooks(this.#entityClass, "afterPaginate", paginator);
		await fireHooks(this.#entityClass, "afterFetch", items);
		return paginator;
	}

	/**
	 * Cursor-based pagination — base64 opaque keyset, multi-column aware.
	 *
	 * `orderBy` can be a single column (`'created_at'`) or a tuple
	 * (`['created_at', 'id']`) for stable tie-breaking. The cursor encodes
	 * the last row's values for every ordering column, and the next page
	 * query uses a lexicographic tuple predicate:
	 *
	 *     (col1, col2) > (?, ?)   ≡   col1 > ?  OR (col1 = ? AND col2 > ?)
	 *
	 * Expanded into a disjunctive form because not every supported dialect
	 * accepts row-value comparisons.
	 */
	async cursorPaginate(opts: {
		cursor?: string;
		limit: number;
		orderBy: string | string[];
		/**
		 * Which way the cursor walks. Default `asc`.
		 *
		 * `desc` is what a newest-first feed needs — the common case for cursor
		 * pagination. The direction was hardcoded to `asc`, and any `orderBy`
		 * already set on the query was overwritten by it without a word.
		 */
		direction?: "asc" | "desc";
	}): Promise<{ items: T[]; nextCursor: string | null; hasMore: boolean }> {
		// Keep BOTH forms: `props` (model property names) to read the cursor value
		// off the hydrated entity, and `cols` (resolved DB columns) for the SQL
		// ORDER BY / WHERE. Mixing them up made a columnName/camelCase order key
		// encode `undefined` into the cursor (entity exposes the property, not the
		// DB column) — an unstable / stuck cursor.
		const props = Array.isArray(opts.orderBy) ? opts.orderBy : [opts.orderBy];
		const cols = props.map((c) => this.#resolveColumn(c));
		if (cols.length === 0) throw new E_ATLAS_CURSOR_ORDER_REQUIRED();
		const lim = Math.max(1, Math.floor(opts.limit));
		const descending = opts.direction === "desc";
		const clone = this.clone();
		// A multi-row read that hydrates entities: `beforeFetch` on its query,
		// `afterFetch` on the items, as `exec()` does — a filter a hook adds
		// reaches every page. `beforePaginate` stays `paginate()`'s: its
		// `[countQuery, query]` contract has no count query here.
		await fireHooks(this.#entityClass, "beforeFetch", clone.wrapExisting());

		if (opts.cursor) {
			// Cursors arrive from the API boundary (often a query string). Wrap the
			// decode so a malformed cursor produces a controlled user-facing error
			// instead of a raw `SyntaxError` from JSON.parse.
			let decoded: { v: unknown[] };
			try {
				const raw = Buffer.from(opts.cursor, "base64").toString("utf-8");
				const parsed: unknown = JSON.parse(raw);
				decoded =
					isRecordOf(parsed) && Array.isArray(parsed.v)
						? { v: parsed.v }
						: { v: [] };
			} catch {
				throw new E_ATLAS_INVALID_CURSOR([
					`cursorPaginate: malformed cursor '${opts.cursor.slice(0, 32)}…' — ` +
						`must be a base64-encoded JSON object of shape { v: unknown[] }`,
				]);
			}
			if (!Array.isArray(decoded.v) || decoded.v.length !== cols.length) {
				throw new E_ATLAS_INVALID_CURSOR([
					`cursor tuple length mismatch (expected ${cols.length}, got ${decoded.v?.length ?? 0})`,
				]);
			}
			// Build the disjunctive tuple comparison as a nested group of WHEREs.
			clone.where((q) => {
				for (const [i, col] of cols.entries()) {
					q.orWhere((inner) => {
						for (const [j, earlier] of cols.slice(0, i).entries()) {
							inner.where(earlier, decoded.v[j]);
						}
						// The comparison has to follow the walk: `>` reads forward
						// through an ascending order, `<` through a descending one.
						inner.where(col, descending ? "<" : ">", decoded.v[i]);
					});
				}
			});
		}

		clone.#orderBys = cols.map((column) => ({
			column,
			direction: descending ? ("desc" as const) : ("asc" as const),
		}));
		clone.#limit = lim + 1;
		// `#doExec`, not `exec()`: beforeFetch already fired above, and afterFetch
		// receives the page's items, not the look-ahead row.
		const rows = await clone.#doExec();
		const hasMore = rows.length > lim;
		const items = hasMore ? rows.slice(0, lim) : rows;
		await fireHooks(this.#entityClass, "afterFetch", items);
		const last = items.at(-1);
		const nextCursor =
			hasMore && last
				? Buffer.from(
						JSON.stringify({ v: props.map((p) => last[p]) }),
					).toString("base64")
				: null;
		return { items, nextCursor, hasMore };
	}

	/** Thin alias for `offset((page-1)*perPage).limit(perPage)`. */
	forPage(page: number, perPage: number): this {
		const slice = normalizePage(page, perPage);
		this.#offset = slice.offset;
		this.#limit = slice.perPage;
		return this;
	}

	// === Story 29.11 — debug / toQuery / clone ========================================================

	debug(flag = true): this {
		this.#debugFlag = flag;
		return this;
	}

	/**
	 * Attach arbitrary metadata to the `db:query` event this query emits (Adonis
	 * Lucid `reporterData`) — request id, user id, feature flag, … A listener
	 * reads it off `event.reporterData`. Repeated calls merge. Setting it also
	 * forces emission (like {@link debug}), so the data actually reaches a listener.
	 */
	reporterData(data: Record<string, unknown>): this {
		this.#reporterData = { ...this.#reporterData, ...data };
		this.#debugFlag = true;
		return this;
	}

	/**
	 * Context attached to each statement this query runs, so a `db:query`
	 * listener can say which model and which call produced it — and so
	 * {@link debug} can force emission for this query alone.
	 *
	 * Note the connection's own `debug: true` emits every statement regardless;
	 * `meta` only enriches the event and opens the per-query override.
	 */
	#meta(method: string): QueryMeta {
		return {
			model: this.#entityClass.name,
			method,
			debug: this.#debugFlag,
			reporterData: this.#reporterData,
			serverTimeoutMs:
				this.#cancelTimeout && this.#timeoutMs != null
					? this.#timeoutMs
					: undefined,
		};
	}

	/** Returns the compiled SQL with bindings interpolated as dialect-safe literals. */
	toQuery(): string {
		const { sql, params } = this.#compiledNative();
		return interpolateQuery(sql, params);
	}

	/** Deep clone of this query — mutations on the clone never affect the original. */
	clone(): ModelQuery<T> {
		const c = new ModelQuery<T>(
			this.#tableName,
			this.#db,
			this.#hydrateFn,
			this.#entityClass,
			this.#resolveColumn,
			this.#softDeletes,
			this.#dialect,
			this.#prepareValue,
			this.#onDomainEvents,
			this.#scope,
			this.#bindTransaction,
		);
		c.#softScope = this.#softScope;
		c.#wheres = structuredCloneSafe(this.#wheres);
		c.#constraints = structuredCloneSafe(this.#constraints);
		c.#wrapped = structuredCloneSafe(this.#wrapped);
		c.#orderBys = [...this.#orderBys];
		c.#select = [...this.#select];
		c.#limit = this.#limit;
		c.#groupLimit = this.#groupLimit;
		c.#groupOrderBy = this.#groupOrderBy
			? { ...this.#groupOrderBy }
			: undefined;
		c.#offset = this.#offset;
		c.#preloads = new Map(this.#preloads);
		c.#rowTransformers = [...this.#rowTransformers];
		c.#selectSubqueries = structuredClone(this.#selectSubqueries);
		c.#selectRaw = this.#selectRaw.map((s) => ({
			...s,
			params: [...s.params],
		}));
		c.#timeoutMs = this.#timeoutMs;
		c.#cancelTimeout = this.#cancelTimeout;
		c.#joins = this.#joins.map((j) => ({ sql: j.sql, params: [...j.params] }));
		c.#lockMode = this.#lockMode;
		c.#lockModifier = this.#lockModifier;
		c.#sideloaded = this.#sideloaded ? { ...this.#sideloaded } : null;
		c.#distinct = this.#distinct;
		c.#distinctOn = [...this.#distinctOn];
		c.#groupBy = [...this.#groupBy];
		c.#having = structuredCloneSafe(this.#having);
		c.#ctes = this.#ctes.map((e) => ({
			name: e.name,
			query: e.query.clone(),
			recursive: e.recursive,
			materialized: e.materialized,
			columns: e.columns ? [...e.columns] : undefined,
		}));
		c.#unions = this.#unions.map((u) => ({
			query: u.query.clone(),
			all: u.all,
			op: u.op,
		}));
		c.#pivotWheres = structuredCloneSafe(this.#pivotWheres);
		c.#extraPivotColumns = [...this.#extraPivotColumns];
		// Pure closure over pivot metadata — safe to share by reference; it reads the
		// clone's own #pivotWheres at build time (passed in), holding no query state.
		c.#pivotExists = this.#pivotExists;
		c.#scopedPivot = this.#scopedPivot;
		c.#debugFlag = this.#debugFlag;
		c.#reporterData = this.#reporterData
			? { ...this.#reporterData }
			: undefined;
		c.#comments = [...this.#comments];
		return c;
	}

	// === Story 30.2 — update / delete fluent ===========================================================

	/**
	 * Execute a fluent UPDATE (Lucid/Knex `update`). Accepts a `{ col: value }` map
	 * OR a single `(column, value)` pair; a value may be a `db.raw(...)` expression.
	 * Returns affected rows (or the RETURNING rows when `returning` is set).
	 */
	update(column: string, value: unknown): ModelDmlBuilder;
	update(patch: Record<string, unknown>, returning?: string[]): ModelDmlBuilder;
	update(
		patchOrColumn: Record<string, unknown> | string,
		valueOrReturning?: unknown,
	): ModelDmlBuilder {
		const patch =
			typeof patchOrColumn === "string"
				? { [patchOrColumn]: valueOrReturning }
				: patchOrColumn;
		const returning =
			typeof patchOrColumn === "string"
				? undefined
				: isStringList(valueOrReturning)
					? valueOrReturning
					: undefined;
		if (!patch || Object.keys(patch).length === 0) {
			throw new E_ATLAS_EMPTY_UPDATE();
		}
		// Lower each value through prepare (DateTime → ISO, @Column adapters) exactly
		// like BaseRepository's write paths — the fluent update() must not bypass it.
		// A `db.raw(...)` value is emitted as a raw SET expression instead.
		const setPairs = Object.entries(patch).map(([k, v]): [string, unknown] => {
			if (!(v instanceof RawSql)) {
				return [this.#resolveColumn(k), this.#prepareValue(k, v)];
			}
			this.#assertFragmentAllowed("update(db.raw)", v);
			return [this.#resolveColumn(k), v];
		});
		return this.#makeDml(
			(r) => ({
				kind: "update",
				table: this.#tableName,
				set: setPairs,
				wheres: this.#wheresForDml(),
				returning: r,
				ctes: this.#compiledCtes(),
			}),
			returning,
		);
	}

	/**
	 * Execute a fluent DELETE. For a `@SoftDeletes` model this SOFT-deletes the
	 * scoped rows (stamps `deleted_at`) — consistent with the entity-level
	 * `delete()`; use {@link forceDelete} for a hard `DELETE`. For a non-soft-delete
	 * model it issues a hard `DELETE`. Returns affected rows (or rows when
	 * `returning` is set).
	 */
	delete(returning?: string[]): ModelDmlBuilder {
		if (this.#softDeletes) {
			const stampedAt = new Date().toISOString();
			return this.#makeDml(
				(r) => ({
					kind: "update",
					table: this.#tableName,
					set: [[this.#deletedAtColumn(), stampedAt]],
					wheres: this.#wheresForDml(),
					returning: r,
					ctes: this.#compiledCtes(),
				}),
				returning,
			);
		}
		return this.forceDelete(returning);
	}

	/** Hard `DELETE` of the scoped rows, bypassing `@SoftDeletes` (AdonisJS/Lucid `forceDelete`). */
	forceDelete(returning?: string[]): ModelDmlBuilder {
		return this.#makeDml(
			(r) => ({
				kind: "delete",
				table: this.#tableName,
				wheres: this.#wheresForDml(),
				returning: r,
				ctes: this.#compiledCtes(),
			}),
			returning,
		);
	}

	/**
	 * Bulk restore: clear `deleted_at` on the trashed rows matching the user's
	 * predicates (the soft-delete counterpart of {@link delete}). No-op count `0`
	 * on a non-soft-delete model. Independent of the current soft-scope — it always
	 * targets trashed rows (`deleted_at IS NOT NULL`).
	 */
	restore(returning?: string[]): ModelDmlBuilder {
		if (!this.#softDeletes) {
			return new DmlBuilder(
				() => Promise.resolve<number | Record<string, unknown>[]>(0),
				() => ({ sql: "", bindings: [], params: [] }),
				this.#dmlHooks(),
			);
		}
		return this.#makeDml((r) => {
			// The same guards as any write — the relation's key, the scope — with
			// the soft-delete filter turned to the trashed rows.
			const wheres = this.#guardedWheres("only-trashed");
			return {
				kind: "update",
				table: this.#tableName,
				set: [[this.#deletedAtColumn(), null]],
				wheres,
				returning: r,
				ctes: this.#compiledCtes(),
			};
		}, returning);
	}

	// === Story 30.3 — increment / decrement already implemented? check ================================

	increment(column: string, amount?: number): Promise<number>;
	increment(patch: Record<string, number>): Promise<number>;
	increment(
		colOrPatch: string | Record<string, number>,
		amount = 1,
	): Promise<number> {
		return this.#runIncDec("increment", colOrPatch, amount);
	}

	decrement(column: string, amount?: number): Promise<number>;
	decrement(patch: Record<string, number>): Promise<number>;
	decrement(
		colOrPatch: string | Record<string, number>,
		amount = 1,
	): Promise<number> {
		return this.#runIncDec("decrement", colOrPatch, amount);
	}

	// === Story 30.8 — forUpdate / forShare =============================================================

	forUpdate(): this {
		if (this.#dialect === "sqlite") {
			console.warn(
				"[atlas] forUpdate ignored on sqlite (no row-level lock support)",
			);
		} else {
			this.#lockMode = "FOR UPDATE";
		}
		return this;
	}

	forShare(): this {
		if (this.#dialect === "sqlite") {
			console.warn(
				"[atlas] forShare ignored on sqlite (no row-level lock support)",
			);
		} else {
			this.#lockMode = "FOR SHARE";
		}
		return this;
	}

	/** Postgres `FOR NO KEY UPDATE` — a weaker lock that doesn't block FK checks (AdonisJS/Knex). */
	forNoKeyUpdate(): this {
		if (this.#dialect === "postgres") {
			this.#lockMode = "FOR NO KEY UPDATE";
		} else {
			console.warn(
				`[atlas] forNoKeyUpdate ignored on ${this.#dialect} (Postgres-only lock)`,
			);
		}
		return this;
	}

	/** Postgres `FOR KEY SHARE` — the weakest share lock (AdonisJS/Knex). */
	forKeyShare(): this {
		if (this.#dialect === "postgres") {
			this.#lockMode = "FOR KEY SHARE";
		} else {
			console.warn(
				`[atlas] forKeyShare ignored on ${this.#dialect} (Postgres-only lock)`,
			);
		}
		return this;
	}

	/**
	 * Append `SKIP LOCKED` to the lock clause — locked rows are skipped instead of
	 * waited on (AdonisJS/Knex). Requires a base lock (`forUpdate`/`forShare`/…).
	 */
	skipLocked(): this {
		if (this.#dialect === "sqlite") {
			console.warn("[atlas] skipLocked ignored on sqlite (no row-level lock)");
		} else {
			this.#lockModifier = "SKIP LOCKED";
		}
		return this;
	}

	/**
	 * Append `NOWAIT` to the lock clause — error immediately instead of waiting on
	 * a locked row (AdonisJS/Knex). Requires a base lock (`forUpdate`/`forShare`/…).
	 */
	noWait(): this {
		if (this.#dialect === "sqlite") {
			console.warn("[atlas] noWait ignored on sqlite (no row-level lock)");
		} else {
			this.#lockModifier = "NOWAIT";
		}
		return this;
	}

	// === Private helpers ==============================================================================

	#quote(name: string): string {
		return this.#dialect === "mysql" ? `\`${name}\`` : `"${name}"`;
	}

	/** Quote a `table.column` reference on both sides of the dot. */
	#quoteCol(ref: string): string {
		// Validate BEFORE quoting — `#quote` only wraps in quotes/backticks, so an
		// identifier smuggling a `"`/backtick would break out of the quoting on the
		// join path (which the Rust screen doesn't re-validate). Strict
		// `[[schema.]table.]column` grammar (up to 3 dot segments); keeps join
		// helpers injection-safe. Use joinRaw() for anything more complex.
		if (!/^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){0,2}$/.test(ref)) {
			throw new E_UNSAFE_IDENTIFIER([
				`Invalid join/column identifier '${ref}' — expected [[schema.]table.]column (letters, digits, underscore). Use joinRaw() for anything else.`,
			]);
		}
		return ref
			.split(".")
			.map((seg) => this.#quote(seg))
			.join(".");
	}

	#pushJoin(
		kind: "INNER" | "LEFT" | "RIGHT" | "FULL OUTER",
		table: string,
		leftOrBuild: string | ((j: JoinBuilder) => void),
		operatorOrRight?: string,
		right?: string,
	): this {
		const tq = this.#quoteCol(table);
		if (typeof leftOrBuild === "function") {
			const parts: JoinPartMQ[] = [];
			const jb: JoinBuilder = {
				parts,
				on: (l: string, opOrR: string, r?: string) => {
					parts.push(
						r === undefined
							? { kind: "and", left: l, right: opOrR }
							: { kind: "and", left: l, operator: opOrR, right: r },
					);
					return jb;
				},
				andOn: (l: string, opOrR: string, r?: string) => {
					parts.push(
						r === undefined
							? { kind: "and", left: l, right: opOrR }
							: { kind: "and", left: l, operator: opOrR, right: r },
					);
					return jb;
				},
				orOn: (l: string, opOrR: string, r?: string) => {
					parts.push(
						r === undefined
							? { kind: "or", left: l, right: opOrR }
							: { kind: "or", left: l, operator: opOrR, right: r },
					);
					return jb;
				},
				onVal: (l, v) => {
					parts.push({ kind: "and", left: l, value: { v } });
					return jb;
				},
				andOnVal: (l, v) => {
					parts.push({ kind: "and", left: l, value: { v } });
					return jb;
				},
				orOnVal: (l, v) => {
					parts.push({ kind: "or", left: l, value: { v } });
					return jb;
				},
				onIn: (l, values) => {
					parts.push({ kind: "and", left: l, values: [...values] });
					return jb;
				},
				onNotIn: (l, values) => {
					parts.push({
						kind: "and",
						left: l,
						values: [...values],
						notIn: true,
					});
					return jb;
				},
				onNull: (l) => {
					parts.push({ kind: "and", left: l, nullOp: "IS NULL" });
					return jb;
				},
				onNotNull: (l) => {
					parts.push({ kind: "and", left: l, nullOp: "IS NOT NULL" });
					return jb;
				},
				onBetween: (l, range) => {
					parts.push({
						kind: "and",
						left: l,
						between: betweenBounds(l, range),
					});
					return jb;
				},
				onNotBetween: (l, range) => {
					parts.push({
						kind: "and",
						left: l,
						between: betweenBounds(l, range),
						notBetween: true,
					});
					return jb;
				},
				onExists: (sub) => {
					const { sql, params } = this.#resolveUnion(sub).#compiledNative();
					parts.push({ kind: "and", exists: { sql, params, not: false } });
					return jb;
				},
				onNotExists: (sub) => {
					const { sql, params } = this.#resolveUnion(sub).#compiledNative();
					parts.push({ kind: "and", exists: { sql, params, not: true } });
					return jb;
				},
			};
			leftOrBuild(jb);
			// A BASE-table column runs the full model prepare (DateTime→ISO + @Column
			// adapters/casts), keyed by its property. A FOREIGN join column must NOT
			// borrow the root model's adapter for a same-named column on another
			// table — apply only universal type-lowering, matching Knex's
			// model-agnostic join binding.
			const prep = (col: string, v: unknown): unknown => {
				const dot = col.lastIndexOf(".");
				const tablePrefix = dot >= 0 ? col.slice(0, dot) : "";
				const leaf = dot >= 0 ? col.slice(dot + 1) : col;
				const isBaseColumn =
					tablePrefix === "" || sameTableRef(tablePrefix, this.#tableName);
				return isBaseColumn ? this.#prepareValue(leaf, v) : lowerJoinValue(v);
			};
			const params: unknown[] = [];
			const on = parts
				.map((p, i) => {
					const prefix = i === 0 ? "ON" : p.kind === "or" ? "OR" : "AND";
					if (p.exists) {
						params.push(...p.exists.params);
						return `${prefix} ${p.exists.not ? "NOT EXISTS" : "EXISTS"} (${p.exists.sql})`;
					}
					const col = this.#quoteCol(p.left ?? "");
					if (p.nullOp) {
						return `${prefix} ${col} ${p.nullOp}`;
					}
					if (p.between) {
						params.push(
							prep(p.left ?? "", p.between[0]),
							prep(p.left ?? "", p.between[1]),
						);
						return `${prefix} ${col} ${p.notBetween ? "NOT BETWEEN" : "BETWEEN"} ? AND ?`;
					}
					if (p.values) {
						const placeholders = p.values.map(() => "?").join(", ");
						for (const v of p.values) params.push(prep(p.left ?? "", v));
						return `${prefix} ${col} ${p.notIn ? "NOT IN" : "IN"} (${placeholders})`;
					}
					if (p.value) {
						params.push(prep(p.left ?? "", p.value.v));
						return `${prefix} ${col} ${this.#validateJoinOp(p.operator ?? "=")} ?`;
					}
					return `${prefix} ${col} ${this.#validateJoinOp(p.operator ?? "=")} ${this.#quoteCol(p.right ?? "")}`;
				})
				.join(" ");
			this.#joins.push({ sql: `${kind} JOIN ${tq} ${on}`, params });
			return this;
		}
		// String form: 3-arg `(left, right)` or 4-arg `(left, operator, right)`.
		const left = leftOrBuild;
		const operator = right === undefined ? "=" : (operatorOrRight ?? "=");
		const rightCol = right === undefined ? operatorOrRight : right;
		if (rightCol === undefined)
			throw new E_ATLAS_INVALID_JOIN([
				"join() with string form requires both left and right operands",
			]);
		this.#joins.push({
			sql: `${kind} JOIN ${tq} ON ${this.#quoteCol(left)} ${this.#validateJoinOp(operator)} ${this.#quoteCol(rightCol)}`,
			params: [],
		});
		return this;
	}

	/** Allowlist the comparison operator embedded verbatim into a JOIN's ON SQL. */
	#validateJoinOp(op: string): string {
		const t = op.trim();
		const up = t.toUpperCase();
		const allowed = new Set([
			"=",
			"<>",
			"!=",
			"<",
			"<=",
			">",
			">=",
			"LIKE",
			"NOT LIKE",
			"ILIKE",
		]);
		if (allowed.has(t)) return t;
		if (allowed.has(up)) return up;
		throw new E_ATLAS_INVALID_OPERATOR([`Unsupported join operator '${op}'.`]);
	}

	async #runIncDec(
		op: "increment" | "decrement",
		colOrPatch: string | Record<string, number>,
		amount: number,
	): Promise<number> {
		const patch =
			typeof colOrPatch === "string" ? { [colOrPatch]: amount } : colOrPatch;
		const setPairs = Object.entries(patch).map(
			([k, v]): [string, CounterChange] => [
				this.#resolveColumn(k),
				new CounterChange(op, assertCounterAmount(op, k, v)),
			],
		);
		const spec = {
			kind: "update",
			table: this.#tableName,
			set: setPairs,
			wheres: this.#wheresForDml(),
			returning: [],
			ctes: this.#compiledCtes(),
		};
		const compiled = compileStatementNative(spec, this.#dialect);
		const r = await this.#raceTimeout(
			this.#db.execute(
				this.#commentPrefix() + onlyStatement(compiled),
				compiled.params,
				this.#meta("dml"),
			),
		);
		return r.rowsAffected ?? 0;
	}

	/**
	 * The WHERE of a bulk `update()` / `delete()` / `increment()` /
	 * `decrement()`: the very clauses a read of this query compiles, guards
	 * included — the relation's key, the m2m pivot lookup, the scope, the
	 * `@SoftDeletes` filter — so `query().where(x)` denotes the same rows for
	 * `.exec()` as for a write.
	 */
	#wheresForDml(): WhereClause[] {
		return this.#guardedWheres();
	}

	/** Compile a DML spec with the comment prefix — for a lazy builder's `.toSQL()`. */
	#compileDmlSpec(spec: Record<string, unknown>): {
		sql: string;
		bindings: unknown[];
		params: unknown[];
	} {
		const compiled = compileStatementNative(spec, this.#dialect);
		const sql = this.#commentPrefix() + onlyStatement(compiled);
		return { sql, bindings: compiled.params, params: compiled.params };
	}

	/** Hooks a lazy DML builder delegates back to (upsert clauses are N/A on a model query). */
	#dmlHooks(): DmlChainHooks<DatabaseConnection> {
		return {
			onConflict: () => {},
			merge: () => {},
			ignore: () => {},
			returning: (...cols) => {
				for (const c of cols) {
					if (Array.isArray(c)) this.#dmlReturning.push(...c);
					else this.#dmlReturning.push(c);
				}
			},
			timeout: (ms) => {
				this.#timeoutMs = ms;
			},
			comment: (t) => {
				this.comment(t);
			},
			debug: (enabled) => {
				this.debug(enabled);
			},
			reporterData: (data) => {
				this.reporterData(data);
			},
			useTransaction: (trx) => {
				this.useTransaction(trx);
			},
		};
	}

	/** Wrap a DML spec-builder as a lazy, chainable, inspectable {@link DmlBuilder}. */
	#makeDml(
		build: (returning: string[]) => Record<string, unknown>,
		paramReturning?: string[],
	): ModelDmlBuilder {
		const resolved = () =>
			[...(paramReturning ?? []), ...this.#dmlReturning].map((c) =>
				this.#resolveSelect(c),
			);
		return new DmlBuilder(
			() => {
				const r = resolved();
				return this.#runDml(build(r), r);
			},
			() => this.#compileDmlSpec(build(resolved())),
			this.#dmlHooks(),
		);
	}

	/** Compile + run a DML spec: returns affected-row count, or rows when `returning` is set. */
	async #runDml(
		spec: Record<string, unknown>,
		returning?: string[],
	): Promise<number | Record<string, unknown>[]> {
		const compiled = compileStatementNative(spec, this.#dialect);
		if (returning && returning.length > 0) {
			return this.#raceTimeout(
				this.#db.query<Record<string, unknown>>(
					this.#commentPrefix() + onlyStatement(compiled),
					compiled.params,
					this.#meta("dml"),
				),
			);
		}
		const r = await this.#raceTimeout(
			this.#db.execute(
				this.#commentPrefix() + onlyStatement(compiled),
				compiled.params,
				this.#meta("dml"),
			),
		);
		return r.rowsAffected ?? 0;
	}

	/**
	 * !!! DEBUG ONLY — DO NOT USE FOR EXECUTION !!!
	 *
	 * Produces a human-readable SQL rendering with bindings inlined. The escape
	 * strategy (double single-quotes) is NOT safe against backslash-based injection
	 * on MySQL or on PostgreSQL with `standard_conforming_strings = off`: the
	 * sequence `\'` closes the string literal and opens an injection vector.
	 *
	 * This function exists ONLY to back `.toQuery()` for copy-paste debugging and
	 * log readability. The production execution path always goes through bound
	 * parameters via the Rust compiler — this escaper is never on the hot path.
	 * If you are tempted to feed `.toQuery()` output into `db.prepare()`, STOP.
	 */
	/**
	 * Build a parenthesised WHERE group from a callback. A throwaway ModelQuery
	 * on the SAME table is used as the scratch builder so the callback can call
	 * any of the usual where* methods, including nested `where(cb)` for deeper
	 * groups. We then copy its accumulated `#wheres` into a `GroupWhere` clause.
	 */
	#buildGroup(type: "and" | "or", callback: WhereCallback): GroupWhere {
		const scratch = new ModelQuery<BaseEntity>(
			this.#tableName,
			this.#db,
			(row) => Object.assign(new this.#entityClass(), row),
			this.#entityClass,
			this.#resolveColumn,
			false,
			this.#dialect,
			this.#prepareValue,
		);
		callback(scratch);
		return { type, kind: "group", conditions: scratch.#wheres };
	}

	#buildExistsClause(
		type: "and" | "or",
		negated: boolean,
		relationName: string,
		callback?: (q: ModelQuery<BaseEntity>) => void,
		countOp?: string,
		countThreshold?: number,
	): ExistsWhere {
		const sub = this.#makeRelationSub(relationName);
		if (callback) callback(sub);
		const spec = sub.#buildSpec();
		if (countOp !== undefined && countThreshold !== undefined) {
			spec.having = [
				{
					column: "COUNT(*)",
					operator: countOp,
					value: countThreshold,
					type: "and",
				},
			];
		}
		return { type, kind: "exists", negated, subquery: spec };
	}

	#pushWhere(
		type: "and" | "or",
		column: string,
		rest: readonly unknown[],
	): this {
		const resolved = this.#resolveColumn(column);
		const { explicit, operator, value } = comparisonTail(rest);
		if (!explicit) {
			// 2-arg form: where(col, value). A `null` value means the caller
			// wants an IS NULL test — `= ?` bound to null never matches in
			// SQL, silently returning zero rows. Mirror whereNull().
			if (value === null) {
				this.#wheres.push({
					type,
					column: resolved,
					operator: "IS NULL",
					value: null,
				});
				return this;
			}
		}
		this.#wheres.push({
			type,
			column: resolved,
			operator,
			value: this.#prep(column, value),
		});
		return this;
	}

	/**
	 * Lower a WHERE/search value (or each element of an array) to its DB form via
	 * the prepare hook — so a `@column.dateTime` DateTime or a `@Column({ prepare })`
	 * adapter column used as a predicate binds the same shape the write path stores.
	 */
	#prep(column: string, value: unknown): unknown {
		// A `db.raw()` value is SQL, not a column value: the compiler inlines it.
		if (value instanceof RawSql) {
			this.#assertFragmentAllowed("where(db.raw)", value);
			return value;
		}
		// `undefined` skips the adapter, which could turn it into a value: the
		// compiler refuses it instead (E_ATLAS_UNDEFINED_BINDING).
		const prep = (v: unknown): unknown =>
			v === undefined ? v : this.#prepareValue(column, v);
		return Array.isArray(value) ? value.map(prep) : prep(value);
	}
}

/**
 * The single statement a compile produced.
 *
 * `compileStatementNative` answers a list because a few specs expand to more
 * than one; the callers here compile specs that do not, and this is where that
 * is stated instead of reading index zero as a value that might not be there.
 */
function onlyStatement(compiled: { statements: string[] }): string {
	const [statement] = compiled.statements;
	if (statement === undefined) {
		throw new E_ATLAS_COMPILE_EMPTY();
	}
	return statement;
}

/**
 * A copy of an IN list. Anything that is not a list (an `undefined` from
 * missing input, a string) is passed on as it is, for the compiler to refuse:
 * spreading it threw a bare TypeError, or split a string into characters.
 */
function copyList(source: unknown): unknown {
	return Array.isArray(source) ? [...source] : source;
}

/**
 * A plucked column value: a scalar (or NULL), never an object, which is all
 * a single column can hand back. The element type is the caller's to name,
 * as with any generic read; what is checked is that it is not a relation.
 */
function isPluckedValue<V>(value: unknown): value is V {
	return value === null || typeof value !== "object";
}

function isRecordOf(value: unknown): value is Record<string, unknown> {
	return typeof value === "object" && value !== null && !Array.isArray(value);
}

function isStringList(value: unknown): value is string[] {
	return Array.isArray(value) && value.every((v) => typeof v === "string");
}
