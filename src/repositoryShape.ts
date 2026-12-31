/**
 * What a repository knows about its entity class: the columns, how a result
 * column maps back to a property, the casts. It depends on the class and not on
 * the connection, and an active-record call (`Post.find(1)`) builds a
 * repository each time, so it is worked out once per class and shared.
 */

import {
	belongsToOwnerKey,
	columnAliasesToColumns,
	columnNameOf,
	columnOfProperty,
	type DateColumnConfig,
	dateColumnsOf,
	defaultRelationForeignKey,
	ensureEntityMetadata,
	getColumnMetadata,
	getPrimaryKey,
	getPrimaryKeyGenerator,
	getRelationMetadata,
	hasSoftDeletes,
	metadataVersion,
	relationKeyColumn,
} from "./decorators/entity.js";
import { getNamingStrategy } from "./naming/NamingStrategy.js";
import {
	castRegistryVersion,
	registerColumnCast,
	registerTableCasts,
} from "./query/native.js";

type EntityClass = Parameters<typeof getColumnMetadata>[0];

/** A `@Column({ prepare })` / `@Column({ consume })` callback. */
export type ColumnAdapter = (
	value: unknown,
	attribute?: string,
	model?: unknown,
) => unknown;

/** Logical column types Postgres won't coerce from a text-bound param. */
const POSTGRES_CAST_TYPES = new Set([
	"timestamp",
	"timestamptz",
	"datetime",
	"date",
	"time",
	"uuid",
	"json",
	"jsonb",
	"numeric",
	"decimal",
	// Nullable integer columns (opt-in via `@Column({ type: 'integer' })`): a JS
	// number binds as a real int, but a JS `null` binds as text, which Postgres
	// won't coerce to int on assignment. Untyped `@Column()` int columns never
	// reach here, so their plain-number bind is untouched.
	"integer",
	"int",
	"bigint",
	"smallint",
	// Nullable boolean / float columns hit the same text-bound-NULL issue.
	"boolean",
	"bool",
	"real",
	"float4",
	"double precision",
	"double",
	"float8",
	"float",
]);

/** Whether a declared `@Column({ type })` is a JSON column. */
function isJsonType(type: string | undefined): boolean {
	if (type === undefined) return false;
	const normalized = type.trim().toLowerCase();
	return normalized === "json" || normalized === "jsonb";
}

/**
 * Snake column → logical type for params needing a Postgres `$N::<type>` cast.
 * sqlx binds JS strings as `text`; Postgres won't implicitly coerce that to
 * timestamp/uuid/date. The Rust compiler applies these on Postgres only.
 */
export function computeCastTypes(
	entityClass: Parameters<typeof getColumnMetadata>[0],
): Record<string, string> {
	const out: Record<string, string> = {};
	// Resolve each property to its real DB column (`@Column({ columnName })`,
	// else the naming strategy): the cast MUST key off the column name that
	// actually appears in the SQL.
	const dbNameOf = (prop: string): string =>
		columnOfProperty(entityClass, prop);
	for (const col of getColumnMetadata(entityClass)) {
		const t = col.type?.toLowerCase();
		if (t && POSTGRES_CAST_TYPES.has(t)) {
			out[columnNameOf(entityClass, col)] = t;
		}
	}
	// `@column.date()` / `@column.dateTime()` columns are tracked in a SEPARATE
	// metadata map (DATE_COLUMNS_KEY) and routinely declared with no explicit
	// `type` — e.g. `@column.dateTime() declare emailVerifiedAt: Date | null`.
	// Their values bind as ISO strings (text), so Postgres needs an explicit
	// `::date` / `::timestamp` cast exactly like the `col.type`-flagged columns
	// above; without it sqlx's text bind hits `column is of type timestamp but
	// expression is of type text`. An explicit recognized `col.type` already set
	// in the loop above wins via `??=`.
	for (const [prop, cfg] of Object.entries(dateColumnsOf(entityClass))) {
		out[dbNameOf(prop)] ??= cfg.dateOnly ? "date" : "timestamp";
	}
	// A uuid-strategy primary key is generated app-side as a string.
	if (getPrimaryKeyGenerator(entityClass) === "uuid") {
		const pk = getPrimaryKey(entityClass) ?? "id";
		out[dbNameOf(pk)] ??= "uuid";
	}
	return out;
}

/** What every repository of one class shares. Not to be edited. */
export interface RepositoryShape {
	readonly tableName: string;
	readonly primaryKey: string;
	readonly columns: readonly string[];
	readonly columnSet: ReadonlySet<string>;
	readonly softDeletes: boolean;
	readonly dateColumns: Readonly<Record<string, DateColumnConfig>>;
	readonly jsonColumns: ReadonlySet<string>;
	readonly columnPrepares: ReadonlyMap<string, ColumnAdapter>;
	readonly columnConsumes: ReadonlyMap<string, ColumnAdapter>;
	readonly validColumns: ReadonlySet<string>;
	/** Property or column name -> column. */
	readonly columnMap: ReadonlyMap<string, string>;
	/** Column -> property. */
	readonly columnByDbName: ReadonlyMap<string, string>;
	/** `columnsForSelect()` alias -> column. */
	readonly columnByAlias: ReadonlyMap<string, string>;
	readonly castTypes: Readonly<Record<string, string>>;
	/** Result column name -> property, filled as rows are read. */
	readonly resultKeyTargets: Map<string, string | null>;
}

/**
 * The statics a shape was worked out from. They can be assigned at any moment
 * without a decorator to tell, so they are read again on each use.
 */
class StaticsRead {
	readonly #reads: { on: object; name: string; value: unknown }[] = [];
	readonly #aliasPrefixes: { on: object; value: unknown }[] = [];

	/** Remember what the naming of `entityClass` and its key depend on now. */
	add(entityClass: EntityClass): void {
		this.#read(entityClass, "primaryKey");
		this.#aliasPrefixes.push({
			on: entityClass,
			value: ownAliasPrefix(entityClass),
		});
		for (
			let level: object | null = entityClass;
			level && level !== Function.prototype;
			level = Object.getPrototypeOf(level)
		) {
			this.#read(level, "namingStrategy");
		}
	}

	#read(on: object, name: string): void {
		this.#reads.push({ on, name, value: Reflect.get(on, name) });
	}

	unchanged(): boolean {
		for (const read of this.#reads) {
			if (Reflect.get(read.on, read.name) !== read.value) return false;
		}
		for (const read of this.#aliasPrefixes) {
			if (ownAliasPrefix(read.on) !== read.value) return false;
		}
		return true;
	}
}

/** The class's own `static columnAliasPrefix`: a parent's does not apply to it. */
function ownAliasPrefix(on: object): unknown {
	return Object.hasOwn(on, "columnAliasPrefix")
		? Reflect.get(on, "columnAliasPrefix")
		: undefined;
}

interface KeptShape {
	shape: RepositoryShape;
	metadata: number;
	casts: number;
	statics: StaticsRead;
}

const shapes = new WeakMap<EntityClass, KeptShape>();

/**
 * The shape of `entityClass`, worked out again when a decorator ran, a static
 * it was read from changed, or the registry of casts moved: a cast another
 * repository replaced, or a cleared registry, is published again as it was
 * when every repository published its own.
 */
export function repositoryShapeOf(entityClass: EntityClass): RepositoryShape {
	const kept = shapes.get(entityClass);
	if (
		kept !== undefined &&
		kept.metadata === metadataVersion() &&
		kept.casts === castRegistryVersion() &&
		kept.statics.unchanged()
	) {
		return kept.shape;
	}
	// Read before the work: a class booted on the way moves it, and the shape is
	// then worked out once more rather than kept on a stale number.
	const metadata = metadataVersion();
	const statics = new StaticsRead();
	statics.add(entityClass);
	const shape = computeShape(entityClass);
	publishCasts(entityClass, shape, statics);
	shapes.set(entityClass, {
		shape,
		metadata,
		casts: castRegistryVersion(),
		statics,
	});
	return shape;
}

function computeShape(entityClass: EntityClass): RepositoryShape {
	// Infer the table name (naming strategy / `static table`) when @Entity is
	// absent — AdonisJS Lucid parity, shared with BaseModel via one helper so
	// the Data-Mapper and Active-Record paths agree on the convention.
	const { tableName } = ensureEntityMetadata(entityClass);
	const primaryKey = getPrimaryKey(entityClass) ?? "id";
	const columnsMeta = getColumnMetadata(entityClass);
	const columnPrepares = new Map<string, ColumnAdapter>();
	const columnConsumes = new Map<string, ColumnAdapter>();
	const validColumns = new Set<string>();
	const columnMap = new Map<string, string>();
	const columnByDbName = new Map<string, string>();
	for (const col of columnsMeta) {
		const prop = col.propertyKey;
		if (col.prepare) columnPrepares.set(prop, col.prepare);
		if (col.consume) columnConsumes.set(prop, col.consume);
		// Explicit `@Column({ columnName })`, else the naming strategy.
		const db = columnNameOf(entityClass, col);
		validColumns.add(prop);
		validColumns.add(db);
		columnMap.set(prop, db);
		columnMap.set(db, db);
		// Reverse map for hydration — a DB row keyed by the real column name maps
		// back to the TS property (covers explicit overrides AND the default,
		// where `snakeToCamel(db)` would otherwise mis-resolve an override).
		columnByDbName.set(db, prop);
	}
	const columnByAlias = columnAliasesToColumns(entityClass);
	// PK is registered as a column too (via @PrimaryKey → Column), so the loop
	// above already mapped it, honouring any columnName. Fall back for the rare
	// PK declared outside the column metadata.
	validColumns.add(primaryKey);
	if (!columnMap.has(primaryKey)) {
		const pkDb = getNamingStrategy(entityClass).columnName(primaryKey);
		validColumns.add(pkDb);
		columnMap.set(primaryKey, pkDb);
		columnMap.set(pkDb, pkDb);
		columnByDbName.set(pkDb, primaryKey);
	}
	const columns = columnsMeta.map((c) => c.propertyKey);
	return {
		tableName,
		primaryKey,
		columns,
		columnSet: new Set(columns),
		softDeletes: hasSoftDeletes(entityClass),
		dateColumns: dateColumnsOf(entityClass),
		jsonColumns: new Set(
			columnsMeta
				.filter((col) => isJsonType(col.type))
				.map((col) => col.propertyKey),
		),
		columnPrepares,
		columnConsumes,
		validColumns,
		columnMap,
		columnByDbName,
		columnByAlias,
		castTypes: computeCastTypes(entityClass),
		resultKeyTargets: new Map(),
	};
}

/**
 * Publish the casts of the class's table, and of the foreign keys of its
 * relations, to the registry every compiled statement reads. The fluent
 * `ModelQuery` and the relation loaders never receive a repository's casts:
 * without this, `repo.query().where('id', uuid)` and relation WHEREs fail on
 * Postgres with `operator does not exist: uuid = text`.
 */
function publishCasts(
	entityClass: EntityClass,
	shape: RepositoryShape,
	statics: StaticsRead,
): void {
	const { tableName, primaryKey, castTypes, columnMap } = shape;
	registerTableCasts(tableName, castTypes);
	// Relation FK casts go to the (merging) registry so eager AND lazy relation
	// WHEREs on a uuid FK get `::uuid` even when the FK column wasn't explicitly
	// `@Column({ type })`-typed. A FK references a typed PK whose logical type we
	// know. (m2m FKs live on the pivot table — handled separately via
	// `pivotKeyCasts`.)
	for (const rel of getRelationMetadata(entityClass)) {
		if (rel.type === "manyToMany") continue;
		const related = rel.target();
		statics.add(related);
		if (rel.type === "belongsTo") {
			// FK lives on THIS table, references the related (owner) PK.
			const fk = relationKeyColumn(
				entityClass,
				rel.foreignKey ?? defaultRelationForeignKey(rel.type, related),
			);
			const ownerDb = relationKeyColumn(
				related,
				belongsToOwnerKey(rel, related),
			);
			const cast = computeCastTypes(related)[ownerDb];
			if (cast) registerColumnCast(tableName, fk, cast);
		} else {
			// hasOne / hasMany: FK lives on the RELATED table, references THIS PK.
			const fk = relationKeyColumn(
				related,
				rel.foreignKey ?? defaultRelationForeignKey(rel.type, entityClass),
			);
			const localKey = rel.localKey ?? primaryKey;
			const localColumn =
				columnMap.get(localKey) ??
				getNamingStrategy(entityClass).columnName(localKey);
			const cast = castTypes[localColumn];
			// Boot the related model on demand (Lucid lazy-boot): a related model
			// with only `static table` (no @Entity yet) would otherwise miss its FK
			// cast → a uuid FK relation query compiles without `::uuid` and breaks on
			// Postgres. Mirrors relatedProxy / the preload paths.
			const relatedMeta = ensureEntityMetadata(related);
			if (cast) registerColumnCast(relatedMeta.tableName, fk, cast);
		}
	}
}
