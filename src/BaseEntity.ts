/**
 * BaseEntity — base class for all Atlas entities.
 *
 * Provides:
 * - Domain event accumulation (flushed post-commit through the event bus)
 * - `$extras` bag for ad-hoc / computed columns (32.5)
 * - `$original` snapshot + `$dirty` diff tracking (32.2)
 * - Serialization layer hooks (`@column` serializeAs / serialize) (32.4)
 * - Computed-property collection (32.3)
 *
 * @implements FR29, FR35, stories 32.1 through 32.5
 */

import {
	columnNameOf,
	dateColumnsOf,
	getColumnKeys,
	getColumnMetadata,
	getPrimaryKey,
	getRelationKeys,
	getRelationMetadata,
	perClass,
	relationsByKey,
	serializedNameOf,
	serializedOwnerOf,
} from "./decorators/entity.js";
import {
	addHook,
	capitalize,
	type HookEvent,
	type HookHandler,
} from "./decorators/hooks.js";
import {
	E_ATLAS_FILLABLE_AND_GUARDED,
	E_ATLAS_INTERNAL,
	E_ATLAS_INVALID_ENTITY_CLASS,
	E_ATLAS_NO_REPOSITORY,
	E_EXTRA_PROPERTIES,
	E_MASS_ASSIGNMENT,
} from "./errors.js";
import {
	COLUMN_SERIALIZE_KEY,
	COMPUTED_KEY,
	type ColumnSerializeConfig,
} from "./metadata-keys.js";
import {
	getNamingStrategy,
	type NamingStrategy,
} from "./naming/NamingStrategy.js";

export interface DomainEvent {
	name: string;
	data: Record<string, unknown>;
}

// COMPUTED_KEY / COLUMN_SERIALIZE_KEY / ColumnSerializeConfig moved to
// ./metadata-keys.js to break the BaseEntity ↔ entity-decorator runtime cycle
// (fallow 2026-06-14). Re-exported here for backward compatibility.
export { COLUMN_SERIALIZE_KEY, COMPUTED_KEY };

/** Symbol property key used by entities to back-reference their hydrating repo. */
export const REPO_REF = Symbol.for("atlas:repoRef");

/** Minimal repo-back-reference interface used by `entity.refresh()` / `entity.fresh()` / `entity.loadCount()`. */
export interface EntityRepoRef {
	refresh(entity: BaseEntity): Promise<void>;
	fresh(entity: BaseEntity): Promise<BaseEntity>;
	loadCount(
		entity: BaseEntity,
		relationName: string,
		alias?: string,
	): Promise<void>;
	loadAggregate(
		entity: BaseEntity,
		relationName: string,
		build: (q: unknown) => void,
	): Promise<void>;
	/** Lazy-load a relation onto `entity` — Story 31.10. */
	loadRelation(
		entity: BaseEntity,
		relationName: string,
		callback?: (q: unknown) => void,
	): Promise<void>;
	/** Build a related-entity proxy for fluent create/save + pivot ops — Stories 31.5–31.9. */
	relatedProxy(entity: BaseEntity, relationName: string): RelationProxy;
}

// ─── Relation proxy discriminated union ─────────────────────────────────────
// Stories 31.5–31.9. Each relation type returns a proxy with a `type`
// discriminator so `user.related('skills').type === 'manyToMany' && …` narrows
// to the m2m-specific methods and TS catches misuse at compile time.

interface BaseRelationProxy {
	create(data: Record<string, unknown>): Promise<BaseEntity>;
	save(related: BaseEntity): Promise<void>;
	/** Scoped query builder over the related table (Story 31.9). */
	query(): unknown;
}

interface BulkRelationProxy extends BaseRelationProxy {
	createMany(rows: Array<Record<string, unknown>>): Promise<BaseEntity[]>;
	saveMany(related: BaseEntity[]): Promise<BaseEntity[]>;
}

/** Relation upsert helpers scoped to the parent's FK (AdonisJS hasOne/hasMany). */
interface RelationUpsertProxy {
	firstOrCreate(
		search: Record<string, unknown>,
		defaults?: Record<string, unknown>,
	): Promise<BaseEntity>;
	updateOrCreate(
		search: Record<string, unknown>,
		values: Record<string, unknown>,
	): Promise<BaseEntity>;
}

/** `@HasOne` — single related row. `createMany`/`saveMany` are intentionally absent. */
export interface HasOneRelationProxy
	extends BaseRelationProxy,
		RelationUpsertProxy {
	readonly type: "hasOne";
	/** Throws with a clear "not supported on @HasOne" — exposed as a typed no-op for symmetry. */
	createMany(rows: Array<Record<string, unknown>>): Promise<never>;
	saveMany(related: BaseEntity[]): Promise<never>;
}

/** `@HasMany` — zero or more related rows with bulk write support. */
export interface HasManyRelationProxy
	extends BulkRelationProxy,
		RelationUpsertProxy {
	readonly type: "hasMany";
}

/**
 * `@BelongsTo` — the FK lives on THIS model, so the only writes are `associate`
 * (link an owner) / `dissociate` (clear it). create/save/createMany/saveMany are
 * NOT valid here (they'd inject the FK into the owner table and save this model
 * before it has an owner): they throw at runtime and are typed `Promise<never>`
 * so a caller who narrows to belongsTo gets a compile-time signal too — same
 * pattern as `@HasOne`'s bulk methods. AdonisJS Lucid's belongsTo client exposes
 * only associate/dissociate.
 */
export interface BelongsToRelationProxy extends BulkRelationProxy {
	readonly type: "belongsTo";
	create(data: Record<string, unknown>): Promise<never>;
	save(related: BaseEntity): Promise<never>;
	createMany(rows: Array<Record<string, unknown>>): Promise<never>;
	saveMany(related: BaseEntity[]): Promise<never>;
	/** Set `parent.<fk> = model.<ownerKey>` and save the parent. Rejects null/undefined. */
	associate(model: BaseEntity): Promise<void>;
	/** Clear the FK and save the parent. */
	dissociate(): Promise<void>;
}

/**
 * `@ManyToMany` — the pivot write API.
 *
 * Not the *full* Lucid surface, despite what this used to say. Still missing:
 * `pivotAttributes`/`performSync` on `save`/`saveMany`/`create`/`createMany`
 * (they attach with empty extras), a public `updatePivot` (it exists but only
 * `sync` calls it), `pivotQuery`, and an overridable `relatedKey` (the related
 * primary key is assumed).
 */
export interface ManyToManyRelationProxy extends BulkRelationProxy {
	readonly type: "manyToMany";
	/**
	 * Persist a new related row AND its pivot link, optionally with pivot column
	 * values (Adonis Lucid `create(values, pivotAttributes)`).
	 */
	create(
		data: Record<string, unknown>,
		pivotAttributes?: Record<string, unknown>,
	): Promise<BaseEntity>;
	/** Persist an existing related instance + pivot link, with optional pivot values. */
	save(
		related: BaseEntity,
		pivotAttributes?: Record<string, unknown>,
	): Promise<void>;
	/** Bulk {@link create}; `pivotAttributes[i]` applies to `rows[i]`. */
	createMany(
		rows: Array<Record<string, unknown>>,
		pivotAttributes?: Array<Record<string, unknown>>,
	): Promise<BaseEntity[]>;
	/** Bulk {@link save}; `pivotAttributes[i]` applies to `related[i]`. */
	saveMany(
		related: BaseEntity[],
		pivotAttributes?: Array<Record<string, unknown>>,
	): Promise<BaseEntity[]>;
	/**
	 * A query builder on the PIVOT table itself, scoped to this parent (Adonis
	 * Lucid `pivotQuery`) — read/update/delete pivot rows directly, beyond
	 * attach/detach/sync. Returns the connection-level query builder.
	 */
	pivotQuery(): import("./query/DatabaseQueryBuilder.js").DatabaseQueryBuilder;
	/** Insert pivot rows. Accepts `id[]` or `{ id: extras }`. */
	attach(
		ids: Array<string | number> | Record<string, Record<string, unknown>>,
	): Promise<void>;
	/** Delete pivot rows. No args = delete all for this parent. */
	detach(ids?: Array<string | number>): Promise<void>;
	/**
	 * Diff-compute the target set. `additive=false` (default) removes orphans;
	 * `additive=true` only inserts, never deletes.
	 */
	sync(
		target: Array<string | number> | Record<string, Record<string, unknown>>,
		additive?: boolean,
	): Promise<void>;
}

/**
 * `@HasOneThrough` / `@HasManyThrough` — READ-ONLY two-hop relations. Lucid does
 * NOT expose persistence on a through relation (verified against the Lucid docs):
 * you persist via the intermediate model. `query()` traverses the through table;
 * create/save/createMany/saveMany throw at runtime and are typed `Promise<never>`
 * so a caller who narrows to a through relation gets a compile-time signal too.
 *
 * `@HasManyThrough` is Lucid parity. `@HasOneThrough` is an atlas addition —
 * Lucid has no such relation (checked against adonisjs/lucid `develop`:
 * `src/orm/relations/` holds belongs_to, has_many, has_many_through, has_one and
 * many_to_many, and no hasOneThrough appears in its types). It is the same
 * two-hop traversal returning a single row instead of an array.
 */
export interface HasManyThroughRelationProxy extends BulkRelationProxy {
	readonly type: "hasOneThrough" | "hasManyThrough";
	create(data: Record<string, unknown>): Promise<never>;
	save(related: BaseEntity): Promise<never>;
	createMany(rows: Array<Record<string, unknown>>): Promise<never>;
	saveMany(related: BaseEntity[]): Promise<never>;
}

export type RelationProxy =
	| HasOneRelationProxy
	| HasManyRelationProxy
	| BelongsToRelationProxy
	| ManyToManyRelationProxy
	| HasManyThroughRelationProxy;

export type { ColumnSerializeConfig };

const NO_KEYS: ReadonlySet<string> = new Set<string>();

/**
 * Internal reserved keys on BaseEntity that must never be treated as database
 * columns or serialized as data. Used by dirty tracking and by `toJSON`.
 */
const INTERNAL_KEYS = new Set<string>([
	"$extras",
	"$original",
	"$sideloaded",
	// Serialization config, not a column. It only needs listing because Lucid
	// serializes from `$attributes` while atlas walks the instance's own
	// properties, so an instance-level `serializeExtras = true` would otherwise
	// come out in the JSON it is configuring.
	"serializeExtras",
]);

/**
 * How a model opts into serializing `$extras` (Lucid `serializeExtras`).
 *
 * `true` nests the bag under `meta`; a function returns the shape to merge
 * verbatim and receives the bag.
 */
export type SerializeExtras =
	boolean | ((extras: Record<string, unknown>) => Record<string, unknown>);

/**
 * Structural (cross-realm-safe) check for a date value exposing `toISO()` — a
 * Chronos `DateTime` and any compatible instance from a duplicated package copy.
 * Used by dirty-tracking to compare date columns by instant, not by reference.
 */
function hasToMillis(v: unknown): v is { toMillis(): number } {
	return (
		typeof v === "object" &&
		v !== null &&
		"toMillis" in v &&
		typeof v.toMillis === "function"
	);
}

function hasToISO(v: unknown): v is { toISO(): string } {
	return (
		typeof v === "object" &&
		v !== null &&
		"toISO" in v &&
		typeof v.toISO === "function"
	);
}

export class BaseEntity {
	/** Index signature — entities have dynamic column properties set by hydrate/create. */
	[key: string]: unknown;

	/**
	 * Register a `before*` hook at runtime — Lucid's
	 * `Model.before('save', handler)`.
	 *
	 * The decorators (`@beforeSave()` and friends) cover a hook that lives in
	 * the entity's own class body. This is for one that does not: a plugin, a
	 * test, or a package wiring itself into an app's models has no class body
	 * to decorate.
	 */
	static before<E extends HookEvent>(
		event: E,
		handler: HookHandler<`before${Capitalize<E>}`>,
	): void {
		// `this`, NOT `BaseEntity`: a static method called as `Widget.before(…)`
		// has `this === Widget`, which is the class the hook must attach to.
		// Biome's noThisInStatic rewrites this to the base class if left alone,
		// and every entity's hooks then land in one shared registry.
		// biome-ignore lint/complexity/noThisInStatic: the subclass is the point
		addHook(this, `before${capitalize(event)}`, handler);
	}

	/** Register an `after*` hook at runtime — Lucid's `Model.after('save', …)`. */
	static after<E extends HookEvent>(
		event: E,
		handler: HookHandler<`after${Capitalize<E>}`>,
	): void {
		// biome-ignore lint/complexity/noThisInStatic: see `before` above
		addHook(this, `after${capitalize(event)}`, handler);
	}

	/** Accumulated domain events — dispatched on the event bus after DB commit. */
	#domainEvents: DomainEvent[] = [];

	/**
	 * `$extras` — bag for ad-hoc/computed values that are NOT declared as `@Column`.
	 * Used by `withCount`, pivot extras, and aggregate loaders. Kept separate from
	 * real columns so persistence (`#entityToRow`) never tries to write them back.
	 *
	 * @implements Story 32.5
	 */
	$extras: Record<string, unknown> = {};

	/**
	 * Sideloaded data — arbitrary context attached to the instance (AdonisJS Lucid
	 * `$sideloaded`), e.g. the current tenant/user threaded through from a query.
	 * Never a column, never dirty-tracked, never serialized. Set it manually;
	 * query-level `.sideload()` auto-propagation to hydrated results is not wired.
	 */
	$sideloaded: Record<string, unknown> = {};

	/**
	 * Snapshot of the column values at the moment this entity was hydrated from
	 * the database. Used by dirty tracking (`isDirty`, `$dirty`). Populated by
	 * `BaseRepository.#hydrate` via `markAsPersisted` below; empty for entities
	 * built in memory with `new MyEntity()`.
	 *
	 * @implements Story 32.2
	 */
	$original: Record<string, unknown> = {};

	// — Lifecycle state (AdonisJS Lucid parity). Kept in `#`-private fields so they
	//   never leak into `Object.keys(this)` / `$dirty` / `$original` / `toJSON`.
	#persisted = false;
	#deleted = false;
	#local = true;
	#forceUpdate = false;

	/**
	 * Force the next `save()` to run an UPDATE even when nothing is dirty — e.g. to
	 * fire DB triggers or re-persist the current state (AdonisJS Lucid
	 * `enableForceUpdate`). The flag is consumed by that save. Chainable.
	 */
	enableForceUpdate(): this {
		this.#forceUpdate = true;
		return this;
	}

	/** @internal Read-and-clear the force-update flag — called by `BaseRepository`. */
	$consumeForceUpdate(): boolean {
		const forced = this.#forceUpdate;
		this.#forceUpdate = false;
		return forced;
	}

	/**
	 * `true` once the row exists in the database — after `save()`/`create()`
	 * inserts it or a fetch hydrates it. AdonisJS Lucid `$isPersisted`.
	 */
	get $isPersisted(): boolean {
		return this.#persisted;
	}

	/** Inverse of {@link $isPersisted} — a never-persisted instance. Lucid `$isNew`. */
	get $isNew(): boolean {
		return !this.#persisted;
	}

	/**
	 * `true` when the instance originated in memory (`new Model()` / `create()`),
	 * `false` when it was fetched from the database. Lucid `$isLocal`.
	 */
	get $isLocal(): boolean {
		return this.#local;
	}

	/**
	 * `true` once `delete()` has removed the row; the instance must not be saved
	 * again. Lucid `$isDeleted`.
	 */
	get $isDeleted(): boolean {
		return this.#deleted;
	}

	/** The primary-key column's current value. Lucid `$primaryKeyValue`. */
	get $primaryKeyValue(): unknown {
		const pk = getPrimaryKey(entityClassOf(this));
		return pk === undefined ? undefined : this[pk];
	}

	/** @internal Repository marks the instance deleted after DELETE. */
	markAsDeleted(): void {
		this.#deleted = true;
	}

	/** @internal Repository flags a DB-originated instance (`$isLocal = false`). */
	markAsFromDatabase(): void {
		this.#local = false;
	}

	/**
	 * @internal Revert a fresh INSERT that was rolled back — the row never
	 * persisted, so the instance must report `$isNew` again. Named safety
	 * deviation from Lucid (which keeps `$isPersisted` after rollback): without
	 * this, a later `parent.related('x').create(...)` reads `$isPersisted === true`,
	 * skips re-saving the parent, and writes a child with a foreign key pointing at
	 * a phantom row. Only used for instances that were provably not persisted
	 * before the failed batch.
	 */
	markAsNotPersisted(): void {
		this.#persisted = false;
		this.$original = {};
	}

	/** Set a property dynamically (used by hydrate/create). */
	setProp(key: string, value: unknown): void {
		this[key] = value;
	}

	/** Set an `$extras` value (used by `withCount`, pivot extras, aggregate loaders). */
	setExtra(key: string, value: unknown): void {
		this.$extras[key] = value;
	}

	/**
	 * Get an `$extras` value, or `defaultValue` when it is absent. The value is
	 * whatever a loader stored (a count, a pivot column), so it comes back as
	 * `unknown` for the caller to narrow: a type parameter here only asserted
	 * a shape nothing checked.
	 */
	getExtra(key: string, defaultValue?: unknown): unknown {
		return this.$extras[key] ?? defaultValue;
	}

	/**
	 * Freeze the current column values as the "persisted" snapshot. Called by
	 * `BaseRepository.#hydrate` after a SELECT and by `save()` after INSERT/UPDATE
	 * succeeds. From now on, `isDirty()` compares against this snapshot.
	 */
	/**
	 * Freeze the current column values as the persisted snapshot. Atlas uses
	 * **reference-based dirty tracking**: `$original` holds the SAME reference
	 * the hydrator produced, not a deep clone. A column is dirty iff
	 * `Object.is(current, original) === false`.
	 *
	 * **Contract (important)**: to mark an object/array column dirty, the user
	 * MUST reassign it — in-place mutation is undetectable by design:
	 *
	 *     entity.settings = { ...entity.settings, theme: 'dark' }  // ✅ dirty
	 *     entity.settings.theme = 'dark'                           // ❌ NOT detected
	 *
	 * This matches Lucid's contract and gives us O(1) dirty checks + zero
	 * allocations on hydrate. The alternative (deep-equal with cloned snapshot)
	 * was correct but allocated a full copy of every column on every load and
	 * traversed nested JSON on every `save()` — unacceptable for hot paths.
	 *
	 * Rollback can only restore reassigned columns; in-place mutations are
	 * unrecoverable because the snapshot is the same reference as the current
	 * value. Use immutable update patterns if you rely on rollback.
	 *
	 * @implements Story 32.2
	 */
	markAsPersisted(): void {
		const snapshot: Record<string, unknown> = {};
		// Not through `#attributeKeys()`: this runs for every row read, and the
		// list it builds would be thrown away.
		const relationKeys = this.#relationKeys();
		for (const key of Object.keys(this)) {
			if (INTERNAL_KEYS.has(key) || relationKeys.has(key)) continue;
			snapshot[key] = this[key];
		}
		this.$original = snapshot;
		this.#persisted = true;
	}

	/**
	 * Compute the set of columns whose current value differs from `$original`.
	 * Called on demand by `save()` (to emit UPDATEs that only touch dirty cols)
	 * and by lifecycle hooks (e.g. `beforeSave` only rehashes password if dirty).
	 *
	 * @implements Story 32.2
	 */
	get $dirty(): Record<string, unknown> {
		const diff: Record<string, unknown> = {};
		for (const key of this.#attributeKeys()) {
			if (!this.#columnEqualsOriginal(key)) {
				diff[key] = this[key];
			}
		}
		return diff;
	}

	/**
	 * The own keys that are attributes: not bookkeeping, and not a relation.
	 * A preloaded or lazily loaded relation is set on the instance after the
	 * persisted snapshot, so counting it made every preloaded model dirty and
	 * wrote the relation into the UPDATE as if it were a column.
	 */
	#attributeKeys(): string[] {
		const relationKeys = this.#relationKeys();
		return Object.keys(this).filter(
			(key) => !INTERNAL_KEYS.has(key) && !relationKeys.has(key),
		);
	}

	#relationKeys(): ReadonlySet<string> {
		const ctor = this.constructor;
		return isEntityClass(ctor) ? getRelationKeys(ctor) : NO_KEYS;
	}

	/**
	 * Reference-based dirty comparison for a single column — O(1), no allocation.
	 * `Object.is` handles NaN correctly and treats same-reference objects as
	 * equal (the core of the tracking contract — see `markAsPersisted` doc).
	 *
	 * The only structural exception is `Date`: two Date instances representing
	 * the same instant are compared by `getTime()` so hydration through a driver
	 * that rebuilds Date objects from ISO strings doesn't flag spurious dirty.
	 */
	#columnEqualsOriginal(key: string): boolean {
		const current = this[key];
		const original = this.$original[key];
		if (current instanceof Date && original instanceof Date) {
			return current.getTime() === original.getTime();
		}
		// Chronos DateTime: compare by instant, not reference, so re-wrapping the
		// same moment (x = DateTime.from(x), toUTC(), setZone(), a driver
		// rebuilding it) doesn't spuriously flag the column dirty. `toISO()`
		// carries the zone offset, so the same instant in two zones differs.
		if (hasToMillis(current) && hasToMillis(original)) {
			return current.toMillis() === original.toMillis();
		}
		if (hasToISO(current) && hasToISO(original)) {
			return current.toISO() === original.toISO();
		}
		return Object.is(current, original);
	}

	/**
	 * Check whether a specific column is dirty, or whether any column is dirty
	 * when called without arguments.
	 */
	isDirty(field?: string): boolean {
		if (field === undefined) return Object.keys(this.$dirty).length > 0;
		return Object.hasOwn(this.$dirty, field);
	}

	/**
	 * `true` when the instance has unsaved changes since it was hydrated/persisted
	 * (AdonisJS Lucid `$isDirty` getter). Equivalent to `isDirty()` with no args.
	 */
	get $isDirty(): boolean {
		return Object.keys(this.$dirty).length > 0;
	}

	/**
	 * Revert all dirty columns back to their `$original` values.
	 *
	 * Because dirty tracking is reference-based, `rollback` only restores
	 * reassigned columns to their persisted reference. In-place mutations on
	 * object/array columns are NOT recoverable — the snapshot holds the same
	 * reference the user mutated. If you rely on rollback, use immutable
	 * update patterns (`entity.field = { ...entity.field, x: y }`).
	 */
	rollback(): void {
		for (const key of Object.keys(this.$dirty)) {
			this[key] = this.$original[key];
		}
	}

	/**
	 * Repository back-pointer set by `BaseRepository.#hydrate` so instances can
	 * self-refresh / lazy-load. Not serialized (symbol key).
	 *
	 * @implements Story 32.6
	 */
	get [REPO_REF](): EntityRepoRef | undefined {
		return this.#repoRef;
	}

	set [REPO_REF](repo: EntityRepoRef | undefined) {
		this.#repoRef = repo;
	}

	// Private and set by assignment: redefining a hidden property on every row
	// (`Object.defineProperty`) was a third of the cost of reading a list.
	#repoRef: EntityRepoRef | undefined;

	/**
	 * Re-read this entity's row from the database and mutate THIS instance
	 * with the latest values. Throws if the row no longer exists.
	 */
	async refresh(): Promise<this> {
		const repo = this[REPO_REF];
		if (!repo)
			throw new E_ATLAS_NO_REPOSITORY([
				"refresh() requires the entity to be hydrated by a BaseRepository",
			]);
		await repo.refresh(this);
		return this;
	}

	/**
	 * Re-read this entity's row from the database and return a NEW instance.
	 * `this` is NOT mutated. The returned object has the same runtime class
	 * because the repository that produced it is the same one we back-reference.
	 */
	async fresh(): Promise<BaseEntity> {
		const repo = this[REPO_REF];
		if (!repo)
			throw new E_ATLAS_NO_REPOSITORY([
				"fresh() requires the entity to be hydrated by a BaseRepository",
			]);
		return repo.fresh(this);
	}

	/**
	 * Lazy-load a relation count into `this.$extras[alias ?? `${relationName}_count`]`.
	 * Issues a single `SELECT COUNT(*) FROM related WHERE <fk> = ?` for this entity.
	 *
	 * @implements Story 29.2
	 */
	async loadCount(relationName: string, alias?: string): Promise<this> {
		const repo = this[REPO_REF];
		if (!repo)
			throw new E_ATLAS_NO_REPOSITORY([
				"loadCount() requires the entity to be hydrated by a BaseRepository",
			]);
		await repo.loadCount(this, relationName, alias);
		return this;
	}

	/**
	 * Lazy-load a relation aggregate. The builder callback must set the aggregate
	 * via `.sum('col')` / `.avg(...)` / `.min(...)` / `.max(...)` / `.count()` and
	 * an alias via `.as('name')`. The result lands on `this.$extras[alias]`.
	 *
	 *     await user.loadAggregate('posts', q => q.sum('views').as('total_views'))
	 *
	 * @implements Story 29.2
	 */
	async loadAggregate(
		relationName: string,
		build: (q: unknown) => void,
	): Promise<this> {
		const repo = this[REPO_REF];
		if (!repo)
			throw new E_ATLAS_NO_REPOSITORY([
				"loadAggregate() requires the entity to be hydrated by a BaseRepository",
			]);
		await repo.loadAggregate(this, relationName, build);
		return this;
	}

	/**
	 * Lazy-load a relation onto this entity after it was initially fetched.
	 *
	 * @implements Story 31.10
	 */
	async load(
		relationName: string,
		callback?: (q: unknown) => void,
	): Promise<this> {
		const repo = this[REPO_REF];
		if (!repo)
			throw new E_ATLAS_NO_REPOSITORY([
				"load() requires the entity to be hydrated by a BaseRepository",
			]);
		await repo.loadRelation(this, relationName, callback);
		return this;
	}

	/**
	 * Like {@link load} but a no-op when the relation is already populated on this
	 * instance (AdonisJS Lucid `loadOnce`). Chainable.
	 */
	async loadOnce(
		relationName: string,
		callback?: (q: unknown) => void,
	): Promise<this> {
		if (this[relationName] !== undefined) return this;
		return this.load(relationName, callback);
	}

	/**
	 * Return a relation proxy bound to this instance. The proxy exposes
	 * `create` / `createMany` / `save` / `saveMany` that auto-set the FK.
	 *
	 * @implements Story 31.5
	 */
	related(relationName: string): ReturnType<EntityRepoRef["relatedProxy"]> {
		const repo = this[REPO_REF];
		if (!repo)
			throw new E_ATLAS_NO_REPOSITORY([
				"related() requires the entity to be hydrated by a BaseRepository",
			]);
		return repo.relatedProxy(this, relationName);
	}

	/**
	 * Mass-assign columns from a plain payload. Only columns that are in the
	 * class's `static fillable` allowlist (or absent from `static guarded` when
	 * no fillable is declared) are assigned. Every declared column absent from
	 * the payload is reset first, whatever the fillable/guarded lists say, so
	 * the entity reflects exactly what was filled.
	 *
	 * @implements Story 30.7
	 */
	fill(payload: Record<string, unknown>, allowExtraProperties = false): this {
		const { ctor, fillable, guarded } = classInfoOf(this);
		if (fillable && guarded) {
			throw new E_ATLAS_FILLABLE_AND_GUARDED([ctor.name]);
		}
		const allowed = (key: string): boolean => {
			if (fillable) return fillable.includes(key);
			if (guarded) return !guarded.includes(key);
			return true;
		};
		// Reset every declared column (and fillable name) absent from the
		// payload — not only the fillable ones: a model with `guarded`, or with neither list, kept
		// whatever it held before. To keep dirty tracking honest, a hydrated
		// entity gets its persisted `$original` reference back (so the column
		// reads as clean) and a freshly-constructed one loses the property
		// entirely (so `Object.keys(this)` doesn't list a phantom column).
		const hasOriginal = Object.keys(this.$original).length > 0;
		const attributes = new Set([
			...getColumnMetadata(ctor).map((c) => c.propertyKey),
			...(fillable ?? []),
		]);
		for (const f of attributes) {
			if (f in payload) continue;
			if (hasOriginal && f in this.$original) {
				this[f] = this.$original[f];
			} else {
				delete this[f];
			}
		}
		for (const [k, v] of Object.entries(payload)) {
			this.#assign(ctor, "fill", allowed, k, v, allowExtraProperties);
		}
		return this;
	}

	/**
	 * Apply one payload entry, shared by `fill` and `merge`.
	 *
	 * The key is resolved to its property BEFORE the mass-assignment gate runs:
	 * gating the raw key would let `{ is_admin: true }` past a
	 * `guarded = ['isAdmin']` on its way to being resolved.
	 */
	#assign(
		ctor: typeof BaseEntity,
		operation: "fill" | "merge",
		allowed: (key: string) => boolean,
		key: string,
		value: unknown,
		allowExtraProperties: boolean,
	): void {
		// Mass assignment is the more specific gate and it wins: a key a
		// `fillable` list does not cover is a blocked assignment, not an
		// undeclared column.
		if (!allowed(key)) throw new E_MASS_ASSIGNMENT(ctor.name, key);

		const target = this.#resolveAssignment(key);

		if (target.kind === "ignore") return;

		if (target.kind === "extra") {
			// Lucid keeps an unknown key in `$extras` rather than dropping it:
			// an aggregate or a pivot value travelling with the row is exactly
			// what the bag is for. It is never a column, so it cannot reach an
			// INSERT.
			if (allowExtraProperties) {
				this.$extras[key] = value;
				return;
			}
			throw new E_EXTRA_PROPERTIES(
				`Cannot ${operation} '${key}' on ${ctor.name}: it is not a declared column.`,
				`Declare it with @Column, or pass allowExtraProperties=true to keep extra keys in $extras.`,
			);
		}

		// Checked again under the resolved name: the gate above saw the DB column
		// name, so `{ is_admin: true }` would otherwise walk past a
		// `guarded = ['isAdmin']` on its way to resolving.
		if (target.property !== key && !allowed(target.property)) {
			throw new E_MASS_ASSIGNMENT(ctor.name, target.property);
		}
		this[target.property] = value;
	}

	/**
	 * Where a payload key should land: the property to assign, or why it cannot
	 * be assigned. Lucid's `merge` resolution order, in one place so `fill` and
	 * `merge` cannot drift apart.
	 *
	 * The DB column name resolves to its property (Lucid's
	 * `$keys.columnsToAttributes`): a payload coming straight off an API or a
	 * raw row keys by `created_at`, and refusing it while the model declares
	 * `createdAt` is a false rejection.
	 */
	#resolveAssignment(
		key: string,
	):
		| { kind: "property"; property: string }
		| { kind: "ignore" }
		| { kind: "extra" } {
		const ctor = entityClassOf(this);

		if (this.#knownColumnKeys().has(key))
			return { kind: "property", property: key };

		for (const column of getColumnMetadata(ctor)) {
			if (columnNameOf(ctor, column) === key)
				return { kind: "property", property: column.propertyKey };
		}

		// A relation is set through its own API, never by mass assignment —
		// Lucid ignores the key rather than treating it as an extra.
		for (const relation of getRelationMetadata(ctor)) {
			if (relation.propertyKey === key) return { kind: "ignore" };
		}

		// `$extras`, `$original`, `$sideloaded`: framework state that leaks in
		// when an entity instance is passed as a payload. Not a column, not a
		// typo, and certainly not something to overwrite.
		if (INTERNAL_KEYS.has(key) || key.startsWith("$"))
			return { kind: "ignore" };

		return { kind: "extra" };
	}

	/**
	 * The set of keys `fill`/`merge` treat as declared attributes: `@Column`
	 * property keys, the primary key, and any names the user listed in
	 * `static fillable` / `static guarded` (which reference real columns).
	 * Anything outside this set is an "extra property" rejected unless
	 * `allowExtraProperties` is passed.
	 */
	#knownColumnKeys(): Set<string> {
		const { ctor, fillable, guarded } = classInfoOf(this);
		const keys = new Set(getColumnMetadata(ctor).map((c) => c.propertyKey));
		const pk = getPrimaryKey(ctor);
		if (pk) keys.add(pk);
		for (const k of fillable ?? []) keys.add(k);
		for (const k of guarded ?? []) keys.add(k);
		return keys;
	}

	/**
	 * Throw `E_MASS_ASSIGNMENT` if `key` is blocked by the class's static
	 * `fillable` allowlist / `guarded` denylist — the SAME rule `fill()`/`merge()`
	 * enforce. Repositories call this in `create`/`createMany`/`updateOrCreate` so
	 * those paths cannot bypass mass-assignment protection (a `guarded` column
	 * like `role`/`isAdmin` must not be settable from a plain payload).
	 */
	assertMassAssignable(key: string): void {
		const { ctor, fillable, guarded } = classInfoOf(this);
		if (fillable && guarded) {
			throw new E_ATLAS_FILLABLE_AND_GUARDED([ctor.name]);
		}
		const allowed = fillable
			? fillable.includes(key)
			: guarded
				? !guarded.includes(key)
				: true;
		if (!allowed) throw new E_MASS_ASSIGNMENT(ctor.name, key);
	}

	/**
	 * Patch the entity with a payload, only touching the provided keys. Same
	 * allowlist/blocklist rules as `fill` but preserves fields not present in
	 * the payload.
	 */
	merge(payload: Record<string, unknown>, allowExtraProperties = false): this {
		const { ctor, fillable, guarded } = classInfoOf(this);
		if (fillable && guarded) {
			throw new E_ATLAS_FILLABLE_AND_GUARDED([ctor.name]);
		}
		const allowed = (key: string): boolean => {
			if (fillable) return fillable.includes(key);
			if (guarded) return !guarded.includes(key);
			return true;
		};
		for (const [k, v] of Object.entries(payload)) {
			this.#assign(ctor, "merge", allowed, k, v, allowExtraProperties);
		}
		return this;
	}

	/** Add a domain event to be dispatched after save. */
	addDomainEvent(name: string, data: Record<string, unknown>): void {
		this.#domainEvents.push({ name, data });
	}

	/** Get accumulated domain events (non-destructive read). */
	getDomainEvents(): readonly DomainEvent[] {
		return [...this.#domainEvents];
	}

	/** Clear accumulated domain events. */
	clearDomainEvents(): void {
		this.#domainEvents = [];
	}

	/**
	 * Number of queued domain events — snapshot this BEFORE a transactional write
	 * so a rollback can drop only the events that write added (see
	 * {@link restoreDomainEventsTo}), preserving any the caller queued earlier.
	 */
	domainEventCount(): number {
		return this.#domainEvents.length;
	}

	/**
	 * Truncate the queued domain events back to a floor captured before a
	 * transactional write. On rollback this drops the tx-added events while
	 * KEEPING pre-existing ones (which describe work outside the rolled-back
	 * transaction). Events are append-only (`push`), so the first `n` are the
	 * pre-existing ones. A floor past the current length is a no-op.
	 */
	restoreDomainEventsTo(n: number): void {
		if (n < this.#domainEvents.length)
			this.#domainEvents.length = Math.max(0, n);
	}

	/** Get and clear accumulated domain events atomically. */
	flushDomainEvents(): DomainEvent[] {
		const events = [...this.#domainEvents];
		this.#domainEvents = [];
		return events;
	}

	/** Check if entity has pending domain events. */
	hasDomainEvents(): boolean {
		return this.#domainEvents.length > 0;
	}

	/**
	 * Serialize to JSON — honors per-column `serializeAs` / `serialize`
	 * overrides and `@computed` getters.
	 * `$extras` is merged on top so callers see `withCount` / pivot extras next
	 * to regular columns. `#private` fields are excluded automatically by ES.
	 *
	 * @implements Story 32.4
	 */
	toJSON(): Record<string, unknown> {
		// The built-in serializers return an object made for this call, so it can
		// be completed in place; an override may return one it keeps.
		const attributes = this.serializeAttributes();
		const result =
			this.serializeAttributes === BaseEntity.prototype.serializeAttributes
				? attributes
				: { ...attributes };
		return this.#withExtras(
			Object.assign(
				result,
				this.serializeRelations(),
				this.serializeComputed(),
			),
		);
	}

	/** Add the opted-in `$extras` to a serialized object (see {@link toJSON}). */
	#withExtras(result: Record<string, unknown>): Record<string, unknown> {
		const ctor = entityClassOf(this);
		// $extras (aggregates / pivot values) are serialized only when the model
		// opts in — Lucid parity (default OFF), so internal aggregates never leak
		// into API JSON by default.
		//
		// Lucid reads `serializeExtras` off the INSTANCE. The static form is what
		// atlas shipped, so both are honoured and the instance wins; a model
		// written for either works unchanged.
		const own: unknown = this.serializeExtras;
		const optIn = isSerializeExtras(own)
			? own
			: serializeExtrasOf(Reflect.get(ctor, "serializeExtras"));
		if (!optIn) return result;

		// `true` nests the bag under `meta`, as Lucid does — spreading it at the
		// top level let an aggregate collide with a real column of the same name.
		// A function returns the shape verbatim, so it can choose otherwise.
		if (typeof optIn === "function") {
			return { ...result, ...optIn.call(this, this.$extras) };
		}
		return { ...result, meta: this.$extras };
	}

	/**
	 * Serialize the regular `@column` attributes only — respecting per-column `serializeAs`/`serialize` overrides. Override this
	 * to customize attribute serialization (AdonisJS Lucid `serializeAttributes`).
	 */
	protected serializeAttributes(): Record<string, unknown> {
		const ctor = entityClassOf(this);
		const plan = attributePlanOf(ctor);
		// The strategy is read once per declaring class, not once per column.
		let owner: object | undefined;
		let naming: NamingStrategy | undefined;
		const result: Record<string, unknown> = {};
		for (const key of Object.keys(this)) {
			const known = plan.get(key);
			if (known === undefined) {
				// Neither a column nor a relation: serialized as it is.
				result[key] = this[key];
				continue;
			}
			if (known.skipped) continue;
			let outKey = known.serializeAs;
			if (outKey === undefined) {
				if (naming === undefined || known.owner !== owner) {
					owner = known.owner;
					naming = getNamingStrategy(owner);
				}
				if (known.namedBy !== naming) {
					known.name = naming.serializedName(key);
					known.namedBy = naming;
				}
				outKey = known.name;
			}
			const rawValue = this[key];
			// A @column.dateTime value is a Chronos DateTime; serialize it to an ISO
			// string (AdonisJS Lucid serializes date columns to ISO), unless an
			// explicit @Column({ serialize }) override takes over. Only DECLARED date
			// columns are: a business value object that happens to expose toISO() on
			// another column is left intact.
			result[outKey] = known.config?.serialize
				? // Adonis Lucid signature: (value, attribute, model).
					known.config.serialize(rawValue, key, this)
				: known.isDate && hasToISO(rawValue)
					? rawValue.toISO()
					: rawValue;
		}
		return result;
	}

	/**
	 * Serialize preloaded relations only — honouring each relation's `serializeAs`
	 * (rename, or `null` to hide). Each related entity is serialized through its
	 * own `toJSON` here, as Lucid does: handing back the instance let a later
	 * `serialize({ relations })` pick its raw properties, hidden columns and
	 * `$original` included. Override to customize (AdonisJS Lucid
	 * `serializeRelations`).
	 */
	protected serializeRelations(
		cherryPick?: Record<string, CherryPick>,
	): Record<string, unknown> {
		const ctor = entityClassOf(this);
		const result: Record<string, unknown> = {};
		const relByKey = relationsByKey(ctor);
		if (relByKey.size === 0) return result;
		for (const key of Object.keys(this)) {
			const rel = relByKey.get(key);
			if (!rel) continue;
			if (rel.serializeAs === null) continue;
			const outKey = rel.serializeAs ?? key;
			const nested = cherryPick?.[outKey];
			const value = this[key];
			result[outKey] = Array.isArray(value)
				? value.map((one) => serializeRelated(one, nested))
				: serializeRelated(value, nested);
		}
		return result;
	}

	/**
	 * Serialize `@computed` getters only, each under the naming strategy's
	 * serialized name. Override to customize (AdonisJS Lucid
	 * `serializeComputed`).
	 */
	protected serializeComputed(): Record<string, unknown> {
		const ctor = entityClassOf(this);
		const result: Record<string, unknown> = {};
		for (const prop of getComputedProperties(ctor)) {
			result[serializedNameOf(ctor, prop)] = this[prop];
		}
		return result;
	}

	/**
	 * Plain object of the raw columns + preloaded relations + `$extras`, WITHOUT
	 * any serialization transform (no `serializeAs`, no per-column `serialize`)
	 * — AdonisJS Lucid `toObject()`.
	 */
	toObject(): Record<string, unknown> {
		const out: Record<string, unknown> = {};
		for (const key of Object.keys(this)) {
			if (INTERNAL_KEYS.has(key)) continue;
			out[key] = this[key];
		}
		return { ...out, ...this.$extras };
	}

	/**
	 * Pick / limit what `toJSON()` returns, for one call (Lucid `serialize`).
	 *
	 *     entity.serialize({ fields: ['id', 'title'] })
	 *     entity.serialize({ fields: { omit: ['password'] } })
	 *     entity.serialize({
	 *       fields: ['id'],
	 *       relations: { posts: { fields: ['id', 'title'] } },
	 *     })
	 *
	 * The nested form is what an API needs: a response usually trims the parent
	 * AND its relations, and doing it afterwards means the excluded columns were
	 * already serialized — including the ones deliberately left out.
	 */
	serialize(options?: CherryPick): Record<string, unknown> {
		if (!options) return this.toJSON();
		// `fields` trims the attributes and computed values; each relation is
		// serialized by its own entity with its own options (Lucid
		// `serializeRelations(cherryPick.relations)`), so a column the related
		// model hides cannot be picked back by name.
		const own = selectFields(
			{ ...this.serializeAttributes(), ...this.serializeComputed() },
			options.fields,
		);
		// A related entity assigned to an undeclared property is an attribute
		// here; it still goes through its own serializer, never picked raw.
		for (const [key, nested] of Object.entries(options.relations ?? {})) {
			const value = own[key];
			if (Array.isArray(value)) {
				own[key] = value.map((one) => serializeNested(one, nested));
			} else if (value !== undefined) {
				own[key] = serializeNested(value, nested);
			}
		}
		return this.#withExtras({
			...own,
			...this.serializeRelations(options.relations),
		});
	}
}

/** Which fields to keep — a list, or a pick/omit pair (Lucid `CherryPickFields`). */
export type CherryPickFields =
	readonly string[] | { pick?: readonly string[]; omit?: readonly string[] };

/** Fields to keep, and the same choice again for each relation (Lucid `CherryPick`). */
export interface CherryPick {
	fields?: CherryPickFields;
	relations?: Record<string, CherryPick>;
}

/** A related value as JSON: an entity through its serializer, anything else as is. */
function serializeRelated(value: unknown, options?: CherryPick): unknown {
	return value instanceof BaseEntity ? value.serialize(options) : value;
}

/** A value under a cherry-picked key: an entity serializes itself, a record is picked. */
function serializeNested(value: unknown, options: CherryPick): unknown {
	if (value instanceof BaseEntity) return value.serialize(options);
	return isPlainRecord(value) ? cherryPick(value, options) : value;
}

/** Apply a {@link CherryPick} to an already-serialized object. */
export function cherryPick(
	source: Record<string, unknown>,
	options?: CherryPick,
): Record<string, unknown> {
	if (!options) return source;
	const out = selectFields(source, options.fields);
	for (const [relation, nested] of Object.entries(options.relations ?? {})) {
		const value = out[relation];
		if (Array.isArray(value)) {
			out[relation] = value.map((item) =>
				isPlainRecord(item) ? cherryPick(item, nested) : item,
			);
		} else if (isPlainRecord(value)) {
			out[relation] = cherryPick(value, nested);
		}
	}
	return out;
}

/** Keep the named fields, or drop the omitted ones. */
function selectFields(
	source: Record<string, unknown>,
	fields?: CherryPickFields,
): Record<string, unknown> {
	if (!fields) return { ...source };
	if (isFieldList(fields)) {
		const picked: Record<string, unknown> = {};
		for (const key of fields) {
			if (key in source) picked[key] = source[key];
		}
		return picked;
	}
	const { pick, omit } = fields;
	// `pick` wins when both are given, as Lucid does — the narrower statement
	// of intent.
	if (pick) return selectFields(source, pick);
	const dropped = new Set(omit ?? []);
	const kept: Record<string, unknown> = {};
	for (const [key, value] of Object.entries(source)) {
		if (!dropped.has(key)) kept[key] = value;
	}
	return kept;
}

function isPlainRecord(value: unknown): value is Record<string, unknown> {
	return typeof value === "object" && value !== null && !Array.isArray(value);
}

// ─── Computed / serialize metadata accessors ────────────────────

/** The names of all `@computed` getters declared on the prototype chain. */
const getComputedProperties = perClass((ctor): readonly string[] => {
	const names = new Set<string>();
	let current: object | null = ctor;
	while (current && current !== Function.prototype) {
		const list: unknown = Reflect.getOwnMetadata(COMPUTED_KEY, current);
		if (isStringList(list)) for (const n of list) names.add(n);
		current = Object.getPrototypeOf(current);
	}
	return [...names];
});

/**
 * The serialize config of every column declared on the prototype chain.
 * Applied from the root class down, so a subclass's options for a column
 * replace its parent's, as a Lucid subclass's column definition does; merged
 * from the subclass up, the parent's entry won and a column the subclass hid
 * was serialized anyway.
 */
const getColumnSerializeConfig = perClass(
	(ctor): Readonly<Record<string, ColumnSerializeConfig>> => {
		const chain: object[] = [];
		let current: object | null = ctor;
		while (current && current !== Function.prototype) {
			chain.push(current);
			current = Object.getPrototypeOf(current);
		}
		const config: Record<string, ColumnSerializeConfig> = {};
		for (const level of chain.reverse()) {
			const map: unknown = Reflect.getOwnMetadata(COLUMN_SERIALIZE_KEY, level);
			if (isSerializeConfigMap(map)) Object.assign(config, map);
		}
		return config;
	},
);

/** How `serializeAttributes` writes one of a class's known keys. */
interface AttributePlan {
	/** Bookkeeping, a relation, or a column hidden by `serializeAs: null`. */
	readonly skipped: boolean;
	/** The explicit `serializeAs`; without one the naming strategy names the key. */
	readonly serializeAs: string | undefined;
	readonly config: ColumnSerializeConfig | undefined;
	readonly isDate: boolean;
	/** The class whose naming strategy applies. */
	readonly owner: object;
	/**
	 * The last serialized name and the strategy that gave it. The strategy can
	 * be assigned at any moment, so the name is only good for that one.
	 */
	name: string;
	namedBy: NamingStrategy | undefined;
}

/**
 * The plan of every key a class declares, so a row costs one lookup per
 * property. A property the class does not declare has none.
 */
const attributePlanOf = perClass((ctor): ReadonlyMap<string, AttributePlan> => {
	const configs = getColumnSerializeConfig(ctor);
	const dates = dateColumnsOf(ctor);
	const relations = getRelationKeys(ctor);
	const declared = getColumnKeys(ctor);
	const plan = new Map<string, AttributePlan>();
	for (const key of new Set([
		...INTERNAL_KEYS,
		...relations,
		...declared,
		...Object.keys(configs),
		...Object.keys(dates),
	])) {
		const config = configs[key];
		plan.set(key, {
			skipped:
				INTERNAL_KEYS.has(key) ||
				relations.has(key) ||
				config?.serializeAs === null,
			// A key with options but no column keeps its own name.
			serializeAs: config?.serializeAs ?? (declared.has(key) ? undefined : key),
			config,
			isDate: Object.hasOwn(dates, key),
			owner: serializedOwnerOf(ctor, key),
			name: key,
			namedBy: undefined,
		});
	}
	return plan;
});

// `equalsDeep` was intentionally removed with the move to reference-based
// dirty tracking (Story 32.2 perf revision). The single comparison path is
// `Object.is` in `#columnEqualsOriginal`, with `Date` as the only structural
// exception. If you find yourself wanting a deep-equal here, reach for an
// immutable update pattern at the call site instead — the framework does not
// traverse object columns at save time by design.

/** Whether `value` is `BaseEntity` or a subclass of it. */
export function isEntityClass(value: unknown): value is typeof BaseEntity {
	return (
		typeof value === "function" &&
		(value === BaseEntity || value.prototype instanceof BaseEntity)
	);
}

/**
 * A class a relation resolves to (its target or its through model), checked
 * to be an entity class rather than assumed to be one.
 */
export function entityClassFrom(
	value: unknown,
	what: string,
): typeof BaseEntity {
	if (!isEntityClass(value)) {
		throw new E_ATLAS_INVALID_ENTITY_CLASS([what]);
	}
	return value;
}

/** An entity's class, read without a cast: it is always an entity class. */
function entityClassOf(entity: BaseEntity): typeof BaseEntity {
	const ctor = entity.constructor;
	if (!isEntityClass(ctor)) {
		throw new E_ATLAS_INTERNAL([
			"an entity's constructor must be an entity class",
		]);
	}
	return ctor;
}

function isStringList(value: unknown): value is string[] {
	return Array.isArray(value) && value.every((v) => typeof v === "string");
}

/** An entity's class with its mass-assignment lists (`static fillable` / `guarded`). */
function classInfoOf(entity: BaseEntity): {
	ctor: typeof BaseEntity;
	fillable: string[] | undefined;
	guarded: string[] | undefined;
} {
	const ctor = entityClassOf(entity);
	const fillable: unknown = Reflect.get(ctor, "fillable");
	const guarded: unknown = Reflect.get(ctor, "guarded");
	return {
		ctor,
		fillable: isStringList(fillable) ? fillable : undefined,
		guarded: isStringList(guarded) ? guarded : undefined,
	};
}

function isSerializeExtras(value: unknown): value is SerializeExtras {
	return value === true || value === false || typeof value === "function";
}

function serializeExtrasOf(value: unknown): SerializeExtras | undefined {
	return isSerializeExtras(value) ? value : undefined;
}

/** A field list (`['id', 'name']`), as opposed to a pick/omit pair. */
function isFieldList(fields: CherryPickFields): fields is readonly string[] {
	return Array.isArray(fields);
}

/** The per-column serialize options `@column({ serializeAs, serialize })` records. */
function isSerializeConfigMap(
	value: unknown,
): value is Record<string, ColumnSerializeConfig> {
	return (
		isPlainRecord(value) &&
		Object.values(value).every((v) => typeof v === "object" && v !== null)
	);
}
