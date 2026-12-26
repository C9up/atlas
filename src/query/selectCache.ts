/**
 * Compiled SELECTs, kept by the shape of the query.
 *
 * Compiling a statement writes the spec as JSON, crosses to Rust, and reads
 * JSON back. For a plain SELECT the SQL depends only on the table, columns,
 * operators and paging, never on the compared values, so a repeated
 * `find(id)` paid that round trip to get the same text each time.
 *
 * The Rust compiler stays the only writer of SQL: this keeps what it answered
 * and pairs it with the new values. A spec holding anything whose SQL or
 * parameters are not plainly known here (raw fragments, sub-queries, joins,
 * objects, floats, an `undefined`…) goes to the compiler, which also raises
 * every refusal: only a success is kept.
 */

import {
	type AtlasDialect,
	type CompiledStatement,
	castRegistryVersion,
	compileStatementNative,
} from "./native.js";

/** Shapes kept. The oldest leaves first: paging makes one shape per offset. */
const MAX_SHAPES = 500;
/** A longer IN list makes a long text for a shape unlikely to come back. */
const MAX_LIST = 100;

const shapes = new Map<string, string>();
let shapesVersion = -1;

/** Operators that compare a column to exactly one bound value. */
const COMPARISONS: ReadonlySet<string> = new Set([
	"=",
	"!=",
	"<>",
	">",
	">=",
	"<",
	"<=",
	"LIKE",
	"NOT LIKE",
	"ILIKE",
	"NOT ILIKE",
]);

const SURROGATE = /[\ud800-\udfff]/;

/** Length-prefixed, so no name can pass for the end of one and a second one. */
function part(text: string): string {
	return `${text.length}:${text}`;
}

/**
 * Append `value` as the compiler would hand it back, or answer false when the
 * JSON round trip could change it: a float (parsed by another algorithm), a
 * lone surrogate (refused there), a `Date` or any object (serialized there).
 */
function bind(value: unknown, params: unknown[]): boolean {
	switch (typeof value) {
		case "string":
			if (SURROGATE.test(value)) return false;
			break;
		case "number":
			if (!Number.isSafeInteger(value)) return false;
			// JSON has no negative zero.
			params.push(value === 0 ? 0 : value);
			return true;
		case "boolean":
		case "bigint":
			break;
		default:
			if (value !== null && !(value instanceof Uint8Array)) return false;
	}
	params.push(value);
	return true;
}

function isObject(value: unknown): value is object {
	return typeof value === "object" && value !== null;
}

const GROUP_FIELDS: ReadonlySet<string> = new Set([
	"type",
	"kind",
	"conditions",
	"negated",
]);
const COMPARISON_FIELDS: ReadonlySet<string> = new Set([
	"type",
	"column",
	"operator",
	"value",
]);
const ORDER_FIELDS: ReadonlySet<string> = new Set([
	"kind",
	"column",
	"direction",
]);

/**
 * Whether every field of `entry` is one the shape accounts for. A field left
 * out of the shape would let two different statements share one SQL text, so
 * an entry with anything else in it goes to the compiler.
 */
function onlyHas(entry: object, fields: ReadonlySet<string>): boolean {
	for (const field of Object.keys(entry)) if (!fields.has(field)) return false;
	return true;
}

/** The shape of a WHERE list, its values appended to `params`. */
function wheresShape(wheres: unknown, params: unknown[]): string | undefined {
	if (!Array.isArray(wheres)) return undefined;
	let shape = `${wheres.length}[`;
	for (const clause of wheres) {
		if (!isObject(clause) || !("type" in clause)) return undefined;
		const { type } = clause;
		if (type !== "and" && type !== "or") return undefined;
		shape += type;
		if ("kind" in clause) {
			if (
				clause.kind !== "group" ||
				!("conditions" in clause) ||
				!onlyHas(clause, GROUP_FIELDS)
			)
				return undefined;
			const negated = "negated" in clause ? clause.negated : false;
			if (typeof negated !== "boolean") return undefined;
			const nested = wheresShape(clause.conditions, params);
			if (nested === undefined) return undefined;
			shape += `${negated ? "!" : ""}(${nested}`;
			continue;
		}
		if (
			!("column" in clause && "operator" in clause && "value" in clause) ||
			!onlyHas(clause, COMPARISON_FIELDS)
		)
			return undefined;
		const { column, operator, value } = clause;
		if (typeof column !== "string" || typeof operator !== "string")
			return undefined;
		shape += part(column) + part(operator);
		if (COMPARISONS.has(operator)) {
			if (!bind(value, params)) return undefined;
		} else if (operator === "IN" || operator === "NOT IN") {
			if (!Array.isArray(value) || value.length > MAX_LIST) return undefined;
			for (const item of value) if (!bind(item, params)) return undefined;
			shape += `#${value.length}`;
		} else if (
			(operator !== "IS NULL" && operator !== "IS NOT NULL") ||
			value !== null
		) {
			return undefined;
		}
	}
	return `${shape}]`;
}

function namesShape(names: unknown): string | undefined {
	if (!Array.isArray(names)) return undefined;
	let shape = `${names.length}[`;
	for (const name of names) {
		if (typeof name !== "string") return undefined;
		shape += part(name);
	}
	return `${shape}]`;
}

/** Plain columns only: a raw term carries SQL and bindings of its own. */
function orderShape(terms: unknown): string | undefined {
	if (!Array.isArray(terms)) return undefined;
	let shape = `${terms.length}[`;
	for (const term of terms) {
		if (
			!isObject(term) ||
			!("kind" in term && "column" in term && "direction" in term) ||
			term.kind !== "column" ||
			typeof term.column !== "string" ||
			typeof term.direction !== "string" ||
			!onlyHas(term, ORDER_FIELDS)
		)
			return undefined;
		shape += part(term.column) + part(term.direction);
	}
	return `${shape}]`;
}

/** The part of the shape one field of the spec makes; `undefined` to give up. */
function fieldShape(
	field: string,
	value: unknown,
	params: unknown[],
): string | undefined {
	switch (field) {
		case "kind":
			return value === "select" ? "" : undefined;
		case "table":
			return typeof value === "string" ? part(value) : undefined;
		case "select":
			return namesShape(value);
		case "wheres":
			return wheresShape(value, params);
		case "orderBy":
			return orderShape(value);
		case "limit":
		case "offset":
			if (value === null) return "";
			return typeof value === "number" &&
				Number.isSafeInteger(value) &&
				value >= 0
				? String(value)
				: undefined;
		case "distinct":
			return typeof value === "boolean" ? String(value) : undefined;
		case "lockMode":
			if (value === null) return "";
			return typeof value === "string" ? part(value) : undefined;
		default:
			// Joins, sub-queries, unions, grouping… and any field added later:
			// only their absence is known to leave the SQL alone.
			return value === null || (Array.isArray(value) && value.length === 0)
				? ""
				: undefined;
	}
}

function shapeOf(
	spec: object,
	dialect: AtlasDialect,
	params: unknown[],
): string | undefined {
	let shape: string = dialect;
	for (const [field, value] of Object.entries(spec)) {
		// As in JSON, which drops it.
		if (value === undefined) continue;
		const own = fieldShape(field, value, params);
		if (own === undefined) return undefined;
		shape += `|${field}=${own}`;
	}
	return shape;
}

/** {@link compileStatementNative} for a SELECT, from the kept shapes when it can. */
export function compileSelect(
	spec: object,
	dialect: AtlasDialect,
): CompiledStatement {
	const params: unknown[] = [];
	const shape = shapeOf(spec, dialect, params);
	if (shape === undefined) return compileStatementNative(spec, dialect);
	// A column cast (`$1::uuid`) is part of the text and is declared apart.
	const version = castRegistryVersion();
	if (version !== shapesVersion) {
		shapes.clear();
		shapesVersion = version;
	}
	const known = shapes.get(shape);
	if (known !== undefined) return { statements: [known], params };
	const compiled = compileStatementNative(spec, dialect);
	const [sql] = compiled.statements;
	if (sql !== undefined && compiled.statements.length === 1) {
		if (shapes.size >= MAX_SHAPES) {
			const oldest = shapes.keys().next();
			if (!oldest.done) shapes.delete(oldest.value);
		}
		shapes.set(shape, sql);
	}
	return compiled;
}
