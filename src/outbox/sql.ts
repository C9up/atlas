/**
 * What the outbox store and the delivery guard share: the PostgreSQL check,
 * table-name validation, and the delays they hand to the database clock.
 */

import type { DatabaseConnection } from "../BaseRepository.js";
import {
	E_ATLAS_OUTBOX_INVALID_OPTION,
	E_ATLAS_OUTBOX_UNSUPPORTED,
} from "../errors.js";
import { getAtlasDialect } from "../query/native.js";

const IDENTIFIER = /^[A-Za-z_][A-Za-z0-9_]{0,62}$/;

/** The table name, double-quoted, once it is known to be a plain identifier. */
export function quotedTable(name: string, label: string): string {
	if (!IDENTIFIER.test(name)) {
		throw new E_ATLAS_OUTBOX_INVALID_OPTION([
			`${label}: tableName must be a plain identifier (letters, digits, _; 63 at most), got ${JSON.stringify(name)}`,
		]);
	}
	return `"${name}"`;
}

/** Refuse a connection that is not PostgreSQL: the SQL below is PostgreSQL's. */
export function assertPostgres(
	connection: DatabaseConnection,
	label: string,
): void {
	const dialect = connection.dialect ?? getAtlasDialect();
	if (dialect !== "postgres") {
		throw new E_ATLAS_OUTBOX_UNSUPPORTED([
			`${label} needs a PostgreSQL connection, got ${dialect}`,
		]);
	}
}

/** A delay in milliseconds, checked before it reaches the database. */
export function delayMs(value: number, label: string): number {
	if (!Number.isFinite(value) || value < 0) {
		throw new E_ATLAS_OUTBOX_INVALID_OPTION([
			`${label} must be a finite, non-negative number of milliseconds, got ${value}`,
		]);
	}
	return value;
}

/** A row count, checked before it reaches the database. */
export function rowLimit(value: number, label: string): number {
	if (!Number.isInteger(value) || value <= 0 || value > 10_000) {
		throw new E_ATLAS_OUTBOX_INVALID_OPTION([
			`${label} must be an integer between 1 and 10000, got ${value}`,
		]);
	}
	return value;
}

/** `now()` moved by a bound number of milliseconds: every time is the database's. */
export function nowPlus(placeholder: string): string {
	return `now() + (${placeholder}::double precision * interval '1 millisecond')`;
}

/** A timestamptz the driver hands back (an ISO string) as a Date. */
export function toDate(value: unknown): Date {
	if (value instanceof Date) return value;
	return new Date(String(value));
}
