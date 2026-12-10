/**
 * Naming Strategy — override the snake_case ↔ camelCase convention per-entity.
 *
 * Each entity class can declare `static namingStrategy = new MyStrategy()` to
 * replace the default camelCase ↔ snake_case conversion with its own rules.
 * Used to migrate legacy databases (e.g. PascalCase columns, prefixed tables,
 * custom pivot table names).
 *
 *     class LegacyUser extends BaseEntity {
 *       static namingStrategy = new SnakeCaseSingularStrategy()
 *     }
 *
 * @implements Story 32.7
 */

import { camelToSnake, snakeToCamel } from "../utils/casing.js";

/** Constructor-level hook for a naming override. Defaults to camelCase ↔ snake_case. */
/**
 * The relation a naming rule is being asked about.
 *
 * Every kind the metadata can carry, not a subset: a strategy that answers
 * differently for `belongsTo` — as upstream's own does — must be TOLD which
 * kind it has. Collapsing `hasOne` into `hasMany` at a call site is invisible
 * with the default strategy, which ignores the argument, and wrong with any
 * strategy that reads it.
 */
export type RelationKind =
	| "belongsTo"
	| "hasOne"
	| "hasMany"
	| "hasOneThrough"
	| "hasManyThrough"
	| "manyToMany";

export interface NamingStrategy {
	/** Table name for an entity class, given its constructor name. */
	tableName(className: string): string;
	/** Database column name for a TS property (e.g. `userId` → `user_id`). */
	columnName(propertyName: string): string;
	/** Reverse mapping — DB column back to the TS property. Used by hydrate. */
	propertyName(columnName: string): string;
	/**
	 * Key of a column or `@computed` property in `toJSON()` when it gives no
	 * `serializeAs` of its own. The default strategy keeps the property name.
	 */
	serializedName(propertyName: string): string;
	/** Local key for a belongsTo/hasMany relation (usually the parent PK). */
	relationLocalKey(kind: RelationKind, parentPk: string): string;
	/**
	 * Foreign key ATTRIBUTE for a relation — the model property, camelCase.
	 *
	 * Upstream's method of the same name returns the attribute and runs it
	 * through {@link columnName} to reach a column; this does the same, so a
	 * strategy ported from there behaves as it did. Return `userId`, not
	 * `user_id`: the column is derived from what you return, and returning a
	 * column would send it through the conversion twice.
	 */
	relationForeignKey(
		kind: RelationKind,
		parentClass: string,
		parentPk: string,
	): string;
	/** Default pivot table name for a manyToMany relation. */
	relationPivotTable(aClass: string, bClass: string): string;
	/**
	 * Remap the pagination `meta` key names emitted by `Paginator.toJSON()`
	 * (AdonisJS Lucid `paginationMetaKeys`), e.g. `{ total: 'count', perPage:
	 * 'per_page' }`. Optional — omitted keys keep their default name.
	 */
	paginationMetaKeys?(): Record<string, string>;
}

/**
 * Default strategy — camelCase TS properties, snake_case DB columns, plural
 * snake_case table names, `<parent_name>_<parent_pk>` foreign keys.
 */
export class CamelCaseNamingStrategy implements NamingStrategy {
	tableName(className: string): string {
		// Default: snake_case + plural-s. Entities wanting non-default (e.g. irregular
		// plurals like "people") should override via static `namingStrategy`.
		const snake = camelToSnake(className);
		return snake.endsWith("s") ? snake : `${snake}s`;
	}

	columnName(propertyName: string): string {
		return camelToSnake(propertyName);
	}

	propertyName(columnName: string): string {
		return snakeToCamel(columnName);
	}

	serializedName(propertyName: string): string {
		return propertyName;
	}

	relationLocalKey(_kind: RelationKind, parentPk: string): string {
		return parentPk;
	}

	relationForeignKey(
		_kind: RelationKind,
		parentClass: string,
		parentPk: string,
	): string {
		// The ATTRIBUTE, as upstream returns it: `camelCase(`${Model}_${pk}`)`.
		// Normalising through snake first means a multi-word class or PK is
		// split on its word boundaries before being re-joined — `UserProfile`
		// and `userId` give `userProfileUserId`, not `UserProfile_userId`.
		return snakeToCamel(
			`${camelToSnake(parentClass)}_${camelToSnake(parentPk)}`,
		);
	}

	relationPivotTable(aClass: string, bClass: string): string {
		// Sort alphabetically so `UserSkill` and `SkillUser` collapse to the same name.
		const [x, y] = [camelToSnake(aClass), camelToSnake(bClass)].sort();
		return `${x}_${y}`;
	}

	paginationMetaKeys(): Record<string, string> {
		// snake_case, matching Adonis Lucid's default paginator meta shape — even
		// though model attributes serialize as camelCase, Lucid emits pagination
		// meta in snake_case. Override this method to customize.
		return {
			total: "total",
			perPage: "per_page",
			currentPage: "current_page",
			pageName: "page_name",
			lastPage: "last_page",
			firstPage: "first_page",
			firstPageUrl: "first_page_url",
			lastPageUrl: "last_page_url",
			nextPageUrl: "next_page_url",
			previousPageUrl: "previous_page_url",
		};
	}
}

/** The default singleton — used when an entity doesn't override `static namingStrategy`. */
export const defaultNamingStrategy: NamingStrategy =
	new CamelCaseNamingStrategy();

/**
 * Resolve the naming strategy for an entity class. Walks the prototype chain
 * so subclasses inherit their parent's strategy unless they override.
 */
export function getNamingStrategy(entityClass: object): NamingStrategy {
	let current: object | null = entityClass;
	while (current && current !== Function.prototype) {
		const explicit: unknown = Reflect.get(current, "namingStrategy");
		if (isNamingStrategy(explicit)) return explicit;
		current = Object.getPrototypeOf(current);
	}
	return defaultNamingStrategy;
}

/** A `static namingStrategy` value: an object with the strategy's methods. */
function isNamingStrategy(value: unknown): value is NamingStrategy {
	return (
		typeof value === "object" &&
		value !== null &&
		typeof Reflect.get(value, "tableName") === "function" &&
		typeof Reflect.get(value, "columnName") === "function"
	);
}
