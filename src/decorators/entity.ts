/**
 * Entity decorators — @Entity, @Column, @PrimaryKey, @BelongsTo, @HasMany, @computed
 *
 * @implements FR29, FR30, stories 32.3, 32.4
 */

import "reflect-metadata";
import { E_ATLAS_INVALID_DECORATOR } from "../errors.js";
import {
	COLUMN_SERIALIZE_KEY,
	COMPUTED_KEY,
	type ColumnSerializeConfig,
} from "../metadata-keys.js";
import {
	getNamingStrategy,
	type RelationKind,
} from "../naming/NamingStrategy.js";
import { snakeToCamel } from "../utils/casing.js";

const ENTITY_KEY = Symbol("atlas:entity");
const COLUMNS_KEY = Symbol("atlas:columns");
const PRIMARY_KEY = Symbol("atlas:primary");
const PRIMARY_KEY_GEN = Symbol("atlas:primary-gen");
const RELATIONS_KEY = Symbol("atlas:relations");

/** Auto-generation strategy for `@PrimaryKey({ generated: ... })`. */
export type PrimaryKeyGenerator = "uuid";

export interface PrimaryKeyOptions extends ColumnOptions {
	/**
	 * Auto-generate the primary-key value on INSERT when the entity has none
	 * (undefined). `'uuid'` produces an RFC-4122 v4 string via `crypto.randomUUID()`.
	 * Default: no auto-generation — the column relies on a DB default
	 * (`AUTOINCREMENT`, `SERIAL`, …) or the caller supplies a value.
	 */
	generated?: PrimaryKeyGenerator;
}

export interface EntityMetadata {
	tableName: string;
}

/**
 * Column adapter — the `{ prepare?, consume? }` callback pair shared between
 * `@Column({ prepare, consume })` (entity columns) and `pivotColumnAdapters`
 * (m2m pivot extras). Single source of truth for the adapter shape; both
 * `ColumnOptions` and `ColumnMetadata` extend this interface.
 */
export interface ColumnAdapter {
	/**
	 * Transform the model value before it is persisted (model → DB). Mirror of
	 * Adonis Lucid's `@column.prepare`.
	 *
	 * For entity columns, runs in `#entityToRow`, `#entityToRowPairs`,
	 * `#plainToRowPairs`, `#update`, and `#buildSetPairs`. For m2m pivot extras
	 * (`pivotColumnAdapters`), runs in the `attach()`/`sync()` row builder.
	 *
	 * **You MUST handle `null` and `undefined` yourself** — atlas calls the
	 * callback unconditionally for every value, including null/undefined, so a
	 * naive `(v: Decimal) => v.toString()` will throw on a null column. Return
	 * `null` for null/undefined inputs to preserve nullable semantics.
	 *
	 * For pivot extras specifically: when `attach()` is called with
	 * heterogeneous entries (the same extra key present on some entries and
	 * absent on others), the absent entries back-fill the missing key as
	 * `null` BEFORE `prepare` is called — your adapter must be null-safe even
	 * when no caller wrote null explicitly on that row.
	 *
	 * MUST stay synchronous; the bind layer cannot await before handing values
	 * to the Rust DML compiler. Returning a Promise throws.
	 *
	 * Signature mirrors Adonis Lucid: `(value, attribute, model)`. `attribute` is
	 * the model property key; `model` is the entity instance being persisted, or
	 * `undefined` on query-builder paths that carry no instance (e.g.
	 * `updateWhere`). Both extra args are optional — a one-argument adapter keeps
	 * working unchanged.
	 */
	prepare?: (value: unknown, attribute?: string, model?: unknown) => unknown;
	/**
	 * Transform the raw DB value into the model attribute (DB → model). Mirror
	 * of Adonis Lucid's `@column.consume`. For entity columns, runs in
	 * `#hydrate`. For m2m pivot extras, runs in the `$extras.pivot_<col>`
	 * projection (currently dormant — see `pivotColumnAdapters` JSDoc).
	 *
	 * **You MUST handle `null` and `undefined` yourself** — atlas calls the
	 * callback unconditionally for every present row key, so a naive
	 * `(v: string) => v.trim()` will throw on a null column. Return `null` for
	 * null/undefined inputs to preserve nullable semantics.
	 *
	 * MUST stay synchronous (same constraint as `prepare`).
	 *
	 * Signature mirrors Adonis Lucid: `(value, attribute, model)`. `attribute` is
	 * the model property key; `model` is the entity being hydrated. Both extra
	 * args are optional — a one-argument adapter keeps working unchanged.
	 */
	consume?: (value: unknown, attribute?: string, model?: unknown) => unknown;
}

export interface ColumnMetadata extends ColumnAdapter {
	propertyKey: string;
	type?: string;
	nullable?: boolean;
	default?: unknown;
	serializeAs?: string | null;
	serialize?: (value: unknown, attribute?: string, model?: unknown) => unknown;
	/** Explicit DB column name override (AdonisJS Lucid `columnName`). */
	columnName?: string;
}

export interface ColumnOptions extends ColumnAdapter {
	type?: string;
	nullable?: boolean;
	default?: unknown;
	/**
	 * Map this property to an explicitly-named DB column (AdonisJS Lucid
	 * `columnName`), instead of the model naming strategy's `columnName()`
	 * (camelCase to snake_case by default).
	 * For legacy/non-conventional schemas, e.g. `@Column({ columnName: 'USR_MAIL' })`.
	 */
	columnName?: string;
	/** Rename this column at `toJSON` time. Use `null` to hide it entirely. */
	serializeAs?: string | null;
	/** Transform the value at `toJSON` time (e.g. mask a phone number, coerce a Date). */
	serialize?: (value: unknown, attribute?: string, model?: unknown) => unknown;
}

type Constructor = new (...args: unknown[]) => unknown;

export interface ManyToManyOptions {
	/** Pivot table name joining the two sides (e.g., 'users_roles'). */
	pivotTable: string;
	/** Foreign key in the pivot table pointing to THIS entity (default: `${thisTable}_id`). */
	foreignKey?: string;
	/** AdonisJS spelling of {@link foreignKey}. Both are accepted. */
	pivotForeignKey?: string;
	/** Foreign key in the pivot table pointing to the RELATED entity (default: `${relatedTable}_id`). */
	otherKey?: string;
	/** AdonisJS spelling of {@link otherKey}. Both are accepted. */
	pivotRelatedForeignKey?: string;
	/**
	 * The column ON THE RELATED model that `otherKey` references (Adonis Lucid
	 * `relatedKey`). Defaults to the related model's primary key; override when the
	 * pivot points at a non-PK column of the related side.
	 */
	relatedKey?: string;
	/** Pivot extra columns to project into `$extras.pivot_<col>` on loaded relations (Story 31.8). */
	pivotColumns?: string[];
	/** Auto-write `created_at`/`updated_at` on `attach`/`sync` (Story 31.8). */
	pivotTimestamps?:
		| boolean
		| { createdAt?: string | false; updatedAt?: string | false };
	/**
	 * Per-extra-column adapter map for typed pivot values. Mirrors
	 * `@Column({ prepare, consume })` for entity columns: `prepare` runs on
	 * every `attach()` / `sync()` write, before the value reaches the SQL bind
	 * layer; `consume` runs on every load that projects the extra into
	 * `$extras.pivot_<col>` (Adonis Lucid signature `(value, attribute, model)`).
	 *
	 * Keys are pivot-row column names as written in the SQL (e.g. `amount`);
	 * adapters are reused verbatim from `@c9up/atom/atlas` and friends so a
	 * caller can pass `{ amount: decimalAtlasAdapter }` without wrapping.
	 *
	 * Adapters that are NOT listed here keep current pass-through behaviour
	 * — backward compatible.
	 */
	pivotColumnAdapters?: Record<string, ColumnAdapter>;
}

/** Per-relation key/onQuery overrides (Story 31.3 + 31.4). */
export interface RelationOptions {
	/** Override the parent-side join column (default: parent PK). */
	localKey?: string;
	/** Override the child-side FK (default: `${parentSnake}_id` for hasOne/hasMany, `${relatedSnake}_id` on belongsTo parent row). */
	foreignKey?: string;
	/**
	 * `belongsTo` only — owner (target) side join column (default: related PK),
	 * as the property or the column. `localKey` on a `belongsTo` means the same.
	 */
	ownerKey?: string;
	/** Default constraint applied on every preload + lazy load (Story 31.4). */
	onQuery?: (q: unknown) => void;
	/** `toJSON()` key override — `null` hides the relation from serialization (Story 31.3). */
	serializeAs?: string | null;
}

/** Configuration for `@HasOneThrough` / `@HasManyThrough` — two-hop relations (Story 31.2). */
export interface ThroughOptions extends RelationOptions {
	/** FK on the *intermediate* table that points at the parent (default: `${parentSnake}_id`). */
	firstKey?: string;
	/** FK on the *related* table that points at the intermediate (default: `${intermediateSnake}_id`). */
	secondKey?: string;
	/** Parent-side local join column (default: parent PK). */
	localKey?: string;
	/** Intermediate-side local join column matched by `secondKey` (default: intermediate PK). */
	secondLocalKey?: string;
}

export interface RelationMetadata extends RelationOptions {
	propertyKey: string;
	type:
		| "belongsTo"
		| "hasOne"
		| "hasMany"
		| "hasOneThrough"
		| "hasManyThrough"
		| "manyToMany";
	target: () => Constructor;
	/** Intermediate ("through") model for two-hop relations — Story 31.2. */
	through?: () => Constructor;
	/** Extra through-specific keys. */
	firstKey?: string;
	secondKey?: string;
	secondLocalKey?: string;
	/** ManyToMany pivot configuration — required for type === 'manyToMany'. */
	pivot?: ManyToManyOptions;
}

/** @Entity('table_name') — marks a class as a database entity. */
export function Entity(tableName: string): ClassDecorator {
	return (target) => {
		defineMetadata(ENTITY_KEY, { tableName }, target);
	};
}

/** @Column() — marks a property as a database column. */
function ColumnBase(options?: ColumnOptions): PropertyDecorator {
	return (target, propertyKey) => {
		const columns: ColumnMetadata[] =
			Reflect.getOwnMetadata(COLUMNS_KEY, target.constructor) ?? [];
		const key = String(propertyKey);
		// Deduplicate — @PrimaryKey also calls Column()
		if (!columns.some((c) => c.propertyKey === key)) {
			columns.push({
				propertyKey: key,
				type: options?.type,
				nullable: options?.nullable,
				default: options?.default,
				serializeAs: options?.serializeAs,
				serialize: options?.serialize,
				prepare: options?.prepare,
				consume: options?.consume,
				columnName: options?.columnName,
			});
			defineMetadata(COLUMNS_KEY, columns, target.constructor);
		}

		// Register serialize overrides on a separate map read by BaseEntity.toJSON.
		// Stored per-class so subclasses can override a parent's serializeAs.
		// Every column the class declares gets an entry, an empty one when no
		// option is given: like Lucid's $addColumn, which rebuilds the whole
		// definition, a subclass redeclaring a column takes its own defaults
		// instead of its parent's explicit serializeAs or serialize. An empty
		// entry never replaces an explicit one of the same class, so @PrimaryKey
		// (which calls Column()) and @Column({ serializeAs }) on one property
		// combine in either order.
		const serializeMap: Record<string, ColumnSerializeConfig> =
			Reflect.getOwnMetadata(COLUMN_SERIALIZE_KEY, target.constructor) ?? {};
		if (
			options?.serializeAs !== undefined ||
			options?.serialize !== undefined
		) {
			serializeMap[key] = {
				serializeAs: options.serializeAs,
				serialize: options.serialize,
			};
		} else if (!Object.hasOwn(serializeMap, key)) {
			serializeMap[key] = {};
		}
		defineMetadata(COLUMN_SERIALIZE_KEY, serializeMap, target.constructor);
	};
}

/**
 * @computed() — marks a getter as a computed column that shows up in `toJSON()`.
 * The getter is NEVER read or written during persistence (it's derived from other
 * real columns). Lucid-compatible alias.
 *
 * @implements Story 32.3
 */
export function computed(): MethodDecorator {
	return (target, propertyKey) => {
		const list: string[] =
			Reflect.getOwnMetadata(COMPUTED_KEY, target.constructor) ?? [];
		const key = String(propertyKey);
		if (!list.includes(key)) {
			list.push(key);
			defineMetadata(COMPUTED_KEY, list, target.constructor);
		}
	};
}

// ─── Date / DateTime column sub-decorators (story 32.8) ──────────

export interface DateTimeColumnOptions extends ColumnOptions {
	/** Set the column to `new Date()` on INSERT (like `created_at`). */
	autoCreate?: boolean;
	/** Set the column to `new Date()` on every UPDATE (like `updated_at`). */
	autoUpdate?: boolean;
}

/** Symbol metadata key for per-column date-column config. Read by BaseRepository. */
export const DATE_COLUMNS_KEY = Symbol.for("atlas:dateColumns");

export interface DateColumnConfig {
	/** `true` means the column holds date-only values (no time). */
	dateOnly: boolean;
	autoCreate?: boolean;
	autoUpdate?: boolean;
}

function registerDateColumn(
	target: object,
	propertyKey: string | symbol,
	config: DateColumnConfig,
): void {
	const ctor: unknown = Reflect.get(target, "constructor");
	if (typeof ctor !== "function") {
		throw new E_ATLAS_INVALID_DECORATOR();
	}
	const map: Record<string, DateColumnConfig> =
		Reflect.getOwnMetadata(DATE_COLUMNS_KEY, ctor) ?? {};
	map[String(propertyKey)] = config;
	defineMetadata(DATE_COLUMNS_KEY, map, ctor);
}

/**
 * Keep the date part of an ISO 8601 string.
 *
 * Lucid's `@column.date()` persists `DateTime.toISODate()` — the date alone —
 * while `@column.dateTime()` persists a full instant. atlas ran both through
 * the same serializer, so a date-only column received `2026-03-10T00:00:00Z`.
 * Postgres coerces that, but the column still means a date, and matching Lucid
 * keeps what lands in the row identical between the two ORMs.
 */
export function toISODateOnly(value: string): string {
	const t = value.indexOf("T");
	return t === -1 ? value : value.slice(0, t);
}

/**
 * The day a `DateTime` means, in its own zone, or `undefined` for any other
 * value. Its ISO instant is in UTC, where midnight in Paris is the day before,
 * so the day cannot be cut out of that string. The check is structural, so a
 * `DateTime` from a duplicated `@c9up/chronos` copy is recognised too.
 */
export function ownISODate(value: unknown): string | undefined {
	if (typeof value !== "object" || value === null) return undefined;
	const toISODate: unknown = Reflect.get(value, "toISODate");
	if (typeof toISODate !== "function") return undefined;
	const day: unknown = toISODate.call(value);
	return typeof day === "string" ? day : undefined;
}

/**
 * `@column.date()` — marks a property as a date-only column (YYYY-MM-DD).
 * The raw DB value is hydrated to a JS Date; nulls pass through.
 */
function columnDate(options?: ColumnOptions): PropertyDecorator {
	return (target, propertyKey) => {
		Column(options)(target, propertyKey);
		registerDateColumn(target, propertyKey, { dateOnly: true });
	};
}

/**
 * `@column.dateTime({ autoCreate, autoUpdate })` — marks a property as a
 * timestamp column. Hydrated to JS Date on read.
 *
 * `autoCreate`: BaseRepository sets it to `new Date()` on INSERT.
 * `autoUpdate`: BaseRepository sets it to `new Date()` on every UPDATE.
 *
 * **Time zones.** atlas writes timestamps as UTC (`Date.toISOString()`) and
 * reads them back as UTC (the driver emits a `Z`-suffixed ISO string), so a
 * value WRITTEN THROUGH atlas round-trips correctly regardless of the server's
 * `TZ` — including exact, to-the-second comparisons.
 *
 * The caveat is a Postgres `timestamp WITHOUT time zone` column populated
 * OUTSIDE atlas — a DB-side `DEFAULT now()` / `CURRENT_TIMESTAMP`, raw SQL, or a
 * seed — which stores the server's LOCAL wall-clock; atlas then reads it as UTC,
 * so on a non-UTC host the instant drifts by the server offset. For such columns
 * (DB-side defaults, external writers, or cross-source comparisons) use
 * `timestamptz` — it normalises every writer to UTC. Prefer `timestamptz` for
 * any timestamp you compare exactly.
 */
function columnDateTime(options?: DateTimeColumnOptions): PropertyDecorator {
	return (target, propertyKey) => {
		Column(options)(target, propertyKey);
		registerDateColumn(target, propertyKey, {
			dateOnly: false,
			autoCreate: options?.autoCreate,
			autoUpdate: options?.autoUpdate,
		});
	};
}

/** Options for `@Column.json()`. */
export interface JsonColumnOptions extends ColumnOptions {
	/**
	 * The SQL type the column is declared with. `jsonb` by default — the binary
	 * form, which is what a Postgres schema almost always wants. Pass `'json'`
	 * for the textual one.
	 */
	type?: "json" | "jsonb";
}

/**
 * `@Column.json()` — a column holding a JSON document.
 *
 * The property keeps its JavaScript shape on both sides: assign an object or an
 * array, read an object or an array back. atlas serialises the value when it
 * writes the row and parses it when it reads one, so nothing in the application
 * converts by hand, and every dialect behaves the same — Postgres decodes JSON
 * itself, while SQLite and MySQL store text.
 *
 *   @Column.json() declare metadata: Record<string, unknown> | null
 *   @Column.json({ type: 'json' }) declare tags: string[] | null
 *
 * A `prepare` or `consume` given here still wins: the column is yours to
 * encode differently when the document needs it.
 *
 * Declaring `@Column({ type: 'jsonb' })` does the same thing — the type is what
 * atlas reads — but this says it in one place and cannot be mistyped.
 */
function columnJson(options?: JsonColumnOptions): PropertyDecorator {
	return (target, propertyKey) => {
		Column({ ...options, type: options?.type ?? "jsonb" })(target, propertyKey);
	};
}

/**
 * `@Column()` with its sub-decorators attached: `Column.date()`,
 * `Column.dateTime()`, `Column.json()`.
 *
 * The type carries them too — attaching them to the plain function left
 * `Column.date` working at runtime but unknown to TypeScript, so only the
 * lowercase alias type-checked.
 */
const ColumnWithSubs = Object.assign(ColumnBase, {
	date: columnDate,
	dateTime: columnDateTime,
	json: columnJson,
});

export const Column = ColumnWithSubs;

/**
 * Also exported lowercase, so `import { column } from '@c9up/atlas'` reads the
 * way a schema definition usually does. The same decorator, either spelling.
 */
export const column = ColumnWithSubs;

/**
 * Read the date-column configuration map for an entity class. The prototype
 * chain is applied from the root class down, so a subclass's declaration of a
 * column replaces its parent's.
 */
export function getDateColumnConfig(
	entityClass: object,
): Record<string, DateColumnConfig> {
	const chain: object[] = [];
	let current: object | null = entityClass;
	while (current && current !== Function.prototype) {
		chain.push(current);
		current = Object.getPrototypeOf(current);
	}
	const merged: Record<string, DateColumnConfig> = {};
	for (const level of chain.reverse()) {
		const map: unknown = Reflect.getOwnMetadata(DATE_COLUMNS_KEY, level);
		if (isDateColumnMap(map)) Object.assign(merged, map);
	}
	return merged;
}

/** @PrimaryKey() — marks a property as the primary key. */
export function PrimaryKey(options?: PrimaryKeyOptions): PropertyDecorator {
	return (target, propertyKey) => {
		defineMetadata(PRIMARY_KEY, String(propertyKey), target.constructor);
		if (options?.generated) {
			defineMetadata(PRIMARY_KEY_GEN, options.generated, target.constructor);
		}
		// Register as a column, PROPAGATING the options so a typed PK records its
		// SQL type — needed for the `::uuid` cast in WHERE/INSERT (otherwise a
		// uuid PK compared to a bound string fails `operator does not exist:
		// uuid = text`). A uuid generator implies a uuid column type unless the
		// caller set one explicitly.
		const columnOptions: ColumnOptions = { ...options };
		if (columnOptions.type === undefined && options?.generated === "uuid") {
			columnOptions.type = "uuid";
		}
		Column(columnOptions)(target, propertyKey);
	};
}

/**
 * Read the PK auto-generation strategy declared via `@PrimaryKey({ generated })`.
 * Returns `undefined` when the entity's PK has no generator — caller-supplied
 * or DB-defaulted.
 */
export function getPrimaryKeyGenerator(
	entityClass: object,
): PrimaryKeyGenerator | undefined {
	let current: object | null = entityClass;
	while (current && current !== Function.prototype) {
		const gen: unknown = Reflect.getOwnMetadata(PRIMARY_KEY_GEN, current);
		if (gen === "uuid") return gen;
		current = Object.getPrototypeOf(current);
	}
	return undefined;
}

/** @BelongsTo(() => Related, { foreignKey, ownerKey, onQuery, serializeAs }) */
export function BelongsTo(
	target: () => Constructor,
	options: RelationOptions = {},
): PropertyDecorator {
	return (proto, propertyKey) => {
		addRelation(proto.constructor, {
			propertyKey: String(propertyKey),
			type: "belongsTo",
			target,
			...options,
		});
	};
}

/** @HasOne(() => Related, { localKey, foreignKey, onQuery, serializeAs }) */
export function HasOne(
	target: () => Constructor,
	options: RelationOptions = {},
): PropertyDecorator {
	return (proto, propertyKey) => {
		addRelation(proto.constructor, {
			propertyKey: String(propertyKey),
			type: "hasOne",
			target,
			...options,
		});
	};
}

/** @HasMany(() => Related, { localKey, foreignKey, onQuery, serializeAs }) */
export function HasMany(
	target: () => Constructor,
	options: RelationOptions = {},
): PropertyDecorator {
	return (proto, propertyKey) => {
		addRelation(proto.constructor, {
			propertyKey: String(propertyKey),
			type: "hasMany",
			target,
			...options,
		});
	};
}

/**
 * `@HasOneThrough(() => Related, () => Through, { firstKey, secondKey, localKey, secondLocalKey, onQuery })`
 *
 * An atlas addition — Lucid has no hasOneThrough relation. Same two-hop
 * traversal as {@link HasManyThrough}, returning a single row.
 */
export function HasOneThrough(
	target: () => Constructor,
	through: () => Constructor,
	options: ThroughOptions = {},
): PropertyDecorator {
	return (proto, propertyKey) => {
		addRelation(proto.constructor, {
			propertyKey: String(propertyKey),
			type: "hasOneThrough",
			target,
			through,
			...options,
		});
	};
}

/** @HasManyThrough(() => Related, () => Through, { firstKey, secondKey, localKey, secondLocalKey, onQuery }) */
export function HasManyThrough(
	target: () => Constructor,
	through: () => Constructor,
	options: ThroughOptions = {},
): PropertyDecorator {
	return (proto, propertyKey) => {
		addRelation(proto.constructor, {
			propertyKey: String(propertyKey),
			type: "hasManyThrough",
			target,
			through,
			...options,
		});
	};
}

/** @ManyToMany(() => Related, { pivotTable: 'users_roles' }) */
export function ManyToMany(
	target: () => Constructor,
	options: ManyToManyOptions & RelationOptions,
): PropertyDecorator {
	return (proto, propertyKey) => {
		addRelation(proto.constructor, {
			propertyKey: String(propertyKey),
			type: "manyToMany",
			target,
			// Normalised HERE, once: AdonisJS names these `pivotForeignKey` /
			// `pivotRelatedForeignKey`. Folding them in at the decorator means the
			// half-dozen places that read the pivot keys never learn there are two
			// spellings — and cannot each forget one.
			pivot: {
				...options,
				foreignKey: options.foreignKey ?? options.pivotForeignKey,
				otherKey: options.otherKey ?? options.pivotRelatedForeignKey,
			},
			// `localKey` selects which parent column the pivot FK references
			// (default: the parent PK). Without copying it here the value the type
			// accepts is silently dropped and the pivot always targets the PK.
			localKey: options.localKey,
			onQuery: options.onQuery,
			serializeAs: options.serializeAs,
		});
	};
}

// camelCase aliases matching Adonis Lucid's decorator naming (`@belongsTo`,
// `@hasMany`, `@manyToMany`, …), alongside atlas's PascalCase originals — so a
// migration/model copied from Lucid resolves without renaming. Same decorators,
// same options; just the Lucid-idiomatic spelling.
export const belongsTo = BelongsTo;
export const hasOne = HasOne;
export const hasMany = HasMany;
export const hasOneThrough = HasOneThrough;
export const hasManyThrough = HasManyThrough;
export const manyToMany = ManyToMany;

function addRelation(target: object, relation: RelationMetadata): void {
	const relations: RelationMetadata[] =
		Reflect.getOwnMetadata(RELATIONS_KEY, target) ?? [];
	relations.push(relation);
	defineMetadata(RELATIONS_KEY, relations, target);
}

/**
 * Get the entity metadata of a class: its own `@Entity` (or the one synthesized
 * by {@link ensureEntityMetadata}), never a parent's. A table is not inherited.
 */
export function getEntityMetadata(
	target: Constructor,
): EntityMetadata | undefined {
	return Reflect.getOwnMetadata(ENTITY_KEY, target);
}

/**
 * Return the class's `@Entity` metadata, SYNTHESIZING it when the decorator is
 * absent: an explicit `static table` declared on the class, else the table
 * name the naming strategy derives from the class name. AdonisJS Lucid parity
 * — a model needs no explicit `@Entity('table')`. Used by both `BaseModel` and
 * the `BaseRepository` constructor so the Data-Mapper and Active-Record paths
 * share one convention.
 *
 * The table is never inherited, as Lucid defines it on every model at boot: a
 * subclass without its own `@Entity` or `static table` gets the name of its
 * own class, not its parent's table. Read up the prototype chain, a subclass
 * ran every query against its parent's table.
 */
export function ensureEntityMetadata(target: Constructor): EntityMetadata {
	const own = getEntityMetadata(target);
	if (own) return own;
	const ownTable: unknown = Object.hasOwn(target, "table")
		? Reflect.get(target, "table")
		: undefined;
	const tableName =
		typeof ownTable === "string"
			? ownTable
			: getNamingStrategy(target).tableName(target.name);
	Entity(tableName)(target);
	return { tableName };
}

/**
 * The per-class metadata arrays of `target` and its ancestors, merged from the
 * root class down: an entry the subclass redeclares replaces its parent's in
 * place (Lucid copies the parent's definitions into the subclass at boot).
 * Reading only the first array up the chain dropped every inherited column
 * and relation as soon as a subclass declared one of its own.
 */
function mergedChainMetadata<T extends { propertyKey: string }>(
	key: symbol,
	target: object,
): T[] {
	const chain: object[] = [];
	for (
		let current: object | null = target;
		current && current !== Function.prototype;
		current = Object.getPrototypeOf(current)
	) {
		chain.push(current);
	}
	const merged: T[] = [];
	for (const level of chain.reverse()) {
		const own: T[] | undefined = Reflect.getOwnMetadata(key, level);
		for (const entry of own ?? []) {
			const at = merged.findIndex((e) => e.propertyKey === entry.propertyKey);
			if (at === -1) merged.push(entry);
			else merged[at] = entry;
		}
	}
	return merged;
}

/**
 * Bumped by every write to the per-class metadata below. A merged read of a
 * class is kept until the next write, so the hot paths (hydrating a row,
 * serializing an entity) stop re-walking the prototype chain for it. Writes are
 * the decorators, which run when a class is defined, so after boot the number
 * no longer moves.
 */
let metadataEpoch = 0;

function defineMetadata(key: symbol, value: unknown, target: object): void {
	metadataEpoch++;
	Reflect.defineMetadata(key, value, target);
}

/** @internal Moves with every decorator's write, for what is kept per class elsewhere. */
export function metadataVersion(): number {
	return metadataEpoch;
}

/**
 * `compute`, run once per class and again only after a decorator has written
 * metadata. The value is shared between callers: not to be edited.
 */
export function perClass<T>(
	compute: (target: Constructor) => T,
): (target: Constructor) => T {
	const reads = new WeakMap<Constructor, { epoch: number; value: T }>();
	return (target) => {
		const hit = reads.get(target);
		if (hit !== undefined && hit.epoch === metadataEpoch) return hit.value;
		const value = compute(target);
		reads.set(target, { epoch: metadataEpoch, value });
		return value;
	};
}

/** The merged metadata of one key per class, valid for the epoch it was read at. */
class MergedMetadata<T extends { propertyKey: string }> {
	readonly #key: symbol;
	readonly #reads = new WeakMap<object, { epoch: number; merged: T[] }>();

	constructor(key: symbol) {
		this.#key = key;
	}

	/** A fresh array each time: callers are free to sort or edit it. */
	read(target: object): T[] {
		const hit = this.#reads.get(target);
		if (hit !== undefined && hit.epoch === metadataEpoch) {
			return hit.merged.slice();
		}
		const merged = mergedChainMetadata<T>(this.#key, target);
		this.#reads.set(target, { epoch: metadataEpoch, merged });
		return merged.slice();
	}
}

const mergedColumns = new MergedMetadata<ColumnMetadata>(COLUMNS_KEY);
const mergedRelations = new MergedMetadata<RelationMetadata>(RELATIONS_KEY);

/** Get column metadata for a class, inherited columns included (a fresh array). */
export function getColumnMetadata(target: Constructor): ColumnMetadata[] {
	return mergedColumns.read(target);
}

/** Get primary key property name. A `static primaryKey` (AdonisJS Lucid) wins over the `@PrimaryKey()` decorator. */
export function getPrimaryKey(target: Constructor): string | undefined {
	const staticPk: unknown = Reflect.get(target, "primaryKey");
	if (typeof staticPk === "string" && staticPk) return staticPk;
	return Reflect.getMetadata(PRIMARY_KEY, target);
}

/**
 * The DB column of a declared column. An explicit `@Column({ columnName })`
 * wins; otherwise the naming strategy's `columnName()` decides. Every path that
 * turns a declared property into a column goes through this: queries, writes,
 * hydration, mass assignment, relation keys, `columnsForSelect()`, the schema
 * check.
 *
 * The strategy is the one of the class that DECLARED the column, as upstream
 * does: it resolves the name in the decorator, on the declaring model, and a
 * subclass inherits the resolved definition. It is read here, when the name is
 * needed, rather than frozen when the decorator runs, so a strategy assigned
 * after the class body (`User.namingStrategy = ...`, or on a shared base model
 * in a provider) still applies.
 */
export function columnNameOf(
	target: Constructor,
	column: Pick<ColumnMetadata, "propertyKey" | "columnName">,
): string {
	return (
		column.columnName ||
		getNamingStrategy(
			declaringClassOf(target, column.propertyKey, declaresColumn),
		).columnName(column.propertyKey)
	);
}

/**
 * The alias of a column of `target` (AdonisJS `$getColumnAlias`):
 * `<columnAliasPrefix or table>_<columnName>`. The prefix is read off the class
 * itself, never up the prototype chain: Lucid redefines it on every model at
 * boot, so a parent's does not leak into a subclass that maps another table.
 */
export function columnAliasOf(target: Constructor, columnName: string): string {
	const own: unknown = Object.getOwnPropertyDescriptor(
		target,
		"columnAliasPrefix",
	)?.value;
	const prefix =
		typeof own === "string" ? own : ensureEntityMetadata(target).tableName;
	return `${prefix}_${columnName}`;
}

/**
 * The column of each declared column of `target`, keyed by its alias
 * ({@link columnAliasOf}), so a row selected through `columnsForSelect()`
 * hydrates onto the properties (Lucid `$keys.columnAliasesToAttributes`).
 */
export function columnAliasesToColumns(
	target: Constructor,
): Map<string, string> {
	const byAlias = new Map<string, string>();
	for (const column of getColumnMetadata(target)) {
		const columnName = columnNameOf(target, column);
		byAlias.set(columnAliasOf(target, columnName), columnName);
	}
	return byAlias;
}

/**
 * The key a declared column or `@computed` property serializes under when no
 * explicit `serializeAs` names one: the naming strategy's `serializedName()`
 * (Lucid's default for `serializeAs`). Resolved like {@link columnNameOf}: on
 * the class that declared the property, when the name is needed.
 */
export function serializedNameOf(
	target: Constructor,
	property: string,
): string {
	return getNamingStrategy(serializedOwnerOf(target, property)).serializedName(
		property,
	);
}

/**
 * The class whose naming strategy gives `property` its serialized name: the
 * one that declares it as a column or a computed getter. Kept per class; the
 * strategy is not, since it can be assigned at any moment without a decorator
 * to tell.
 */
export function serializedOwnerOf(
	target: Constructor,
	property: string,
): object {
	const owners = serializedOwners(target);
	let owner = owners.get(property);
	if (owner === undefined) {
		owner = declaringClassOf(
			target,
			property,
			(level, p) => declaresColumn(level, p) || declaresComputed(level, p),
		);
		owners.set(property, owner);
	}
	return owner;
}

/** The declaring class of each property {@link serializedOwnerOf} was asked for. */
const serializedOwners = perClass(() => new Map<string, object>());

/**
 * The DB column of a property of `target`: its declared column when there is
 * one, otherwise the model naming strategy's `columnName()` of the property.
 */
export function columnOfProperty(
	target: Constructor,
	property: string,
): string {
	const column = getColumnMetadata(target).find(
		(c) => c.propertyKey === property,
	);
	return column
		? columnNameOf(target, column)
		: getNamingStrategy(target).columnName(property);
}

/**
 * The class in `target`'s chain whose own metadata declares `property`, as
 * `declares` tells, the closest one first (a subclass that redeclares a
 * property owns it). `target` itself when no class declares it.
 */
function declaringClassOf(
	target: Constructor,
	property: string,
	declares: (level: object, property: string) => boolean,
): object {
	for (
		let current: object | null = target;
		current && current !== Function.prototype;
		current = Object.getPrototypeOf(current)
	) {
		if (declares(current, property)) return current;
	}
	return target;
}

/** Whether `level`'s own `@Column` metadata declares `property`. */
function declaresColumn(level: object, property: string): boolean {
	const own: ColumnMetadata[] | undefined = Reflect.getOwnMetadata(
		COLUMNS_KEY,
		level,
	);
	return own?.some((c) => c.propertyKey === property) ?? false;
}

/** Whether `level`'s own `@computed` metadata declares `property`. */
function declaresComputed(level: object, property: string): boolean {
	const own: string[] | undefined = Reflect.getOwnMetadata(COMPUTED_KEY, level);
	return own?.includes(property) ?? false;
}

/**
 * The DB column a relation key names on `owner`, whether the key was written as
 * the property (`folderId`) or as the column (`folder_id`). A declared column
 * resolves through {@link columnNameOf}; an undeclared key goes through the
 * model naming strategy's `columnName()`, as the query side does with it.
 *
 * Every place a relation reads a raw row, or writes a key into raw SQL, goes
 * through this, so the WHERE that finds the rows and the lookup that attaches
 * them agree on one column. They used to disagree: the query resolved
 * `folderId` to `folder_id`, the grouping read `row.folderId`, and every parent
 * got an empty relation without an error.
 */
export function relationKeyColumn(owner: Constructor, key: string): string {
	for (const col of getColumnMetadata(owner)) {
		const db = columnNameOf(owner, col);
		if (col.propertyKey === key || db === key) return db;
	}
	return getNamingStrategy(owner).columnName(key);
}

/**
 * The key a `@BelongsTo` matches its foreign key against on the related
 * (owner) model: `ownerKey`, or `localKey`, which is the name the same option
 * carries upstream — on a belongs-to, the "local" key is the owner's. Defaults
 * to the related primary key. As written; resolve it with
 * {@link relationKeyColumn} / {@link relationKeyProperty}.
 */
export function belongsToOwnerKey(
	relation: Pick<RelationMetadata, "ownerKey" | "localKey">,
	related: Constructor,
): string {
	return (
		relation.ownerKey ?? relation.localKey ?? getPrimaryKey(related) ?? "id"
	);
}

/**
 * The property a relation key names on `owner`, whether it was written as the
 * property or as the column. Used where a key is read off an entity rather
 * than off a raw row.
 */
export function relationKeyProperty(owner: Constructor, key: string): string {
	for (const col of getColumnMetadata(owner)) {
		const db = columnNameOf(owner, col);
		if (col.propertyKey === key || db === key) return col.propertyKey;
	}
	return snakeToCamel(key);
}

/**
 * The foreign key COLUMN a relation falls back to when none is declared.
 *
 * Goes through the entity's naming strategy rather than hardcoding `_id`, so a
 * model whose primary key is not `id` gets `user_uuid` instead of a `user_id`
 * column that does not exist.
 *
 * The strategy answers with the ATTRIBUTE, as upstream's does; the column comes
 * from running it through the same strategy's `columnName`. Doing the
 * conversion here — the one place a relation resolves a foreign key — is what
 * lets a strategy ported from upstream keep working: it returns `userId` there
 * and `userId` here, and both arrive at `user_id`.
 */
export function defaultRelationForeignKey(
	kind: RelationKind,
	entityClass: Constructor,
): string {
	const pk = getPrimaryKey(entityClass) ?? "id";
	const strategy = getNamingStrategy(entityClass);
	return strategy.columnName(
		strategy.relationForeignKey(kind, entityClass.name, pk),
	);
}

/** Get relation metadata for a class, inherited relations included (a fresh array). */
export function getRelationMetadata(target: Constructor): RelationMetadata[] {
	return mergedRelations.read(target);
}

/**
 * The property names of a class's relations, for code that must tell a
 * relation from a column on every row. Shared: not to be edited.
 */
export const getRelationKeys: (target: Constructor) => ReadonlySet<string> =
	perClass(
		(target) => new Set(getRelationMetadata(target).map((r) => r.propertyKey)),
	);

/** The property names of a class's declared columns. Shared: not to be edited. */
export const getColumnKeys: (target: Constructor) => ReadonlySet<string> =
	perClass(
		(target) => new Set(getColumnMetadata(target).map((c) => c.propertyKey)),
	);

/** {@link getDateColumnConfig}, kept per class. Shared: not to be edited. */
export const dateColumnsOf: (
	target: Constructor,
) => Readonly<Record<string, DateColumnConfig>> = perClass(getDateColumnConfig);

/** A class's relations by property name. Shared: not to be edited. */
export const relationsByKey: (
	target: Constructor,
) => ReadonlyMap<string, RelationMetadata> = perClass(
	(target) =>
		new Map(getRelationMetadata(target).map((r) => [r.propertyKey, r])),
);

// ─── Soft Deletes ────────────────────────────────────────────

const SOFT_DELETE_KEY = Symbol("atlas:softDeletes");

/** @SoftDeletes() — marks entity as soft-deletable via deleted_at column. */
export function SoftDeletes(): ClassDecorator {
	return (target) => {
		defineMetadata(SOFT_DELETE_KEY, true, target);
		// Auto-add deleted_at as a column
		const columns: ColumnMetadata[] =
			Reflect.getOwnMetadata(COLUMNS_KEY, target) ?? [];
		if (!columns.some((c) => c.propertyKey === "deletedAt")) {
			columns.push({
				propertyKey: "deletedAt",
				type: "timestamp",
				nullable: true,
			});
			defineMetadata(COLUMNS_KEY, columns, target);
		}
	};
}

/** Check if an entity class uses soft deletes. */
export function hasSoftDeletes(target: Constructor): boolean {
	return Reflect.getMetadata(SOFT_DELETE_KEY, target) === true;
}

/** The per-property date-column configs `@column.date/dateTime` records. */
function isDateColumnMap(
	value: unknown,
): value is Record<string, DateColumnConfig> {
	return (
		typeof value === "object" &&
		value !== null &&
		Object.values(value).every(
			(v) => typeof v === "object" && v !== null && "dateOnly" in v,
		)
	);
}
