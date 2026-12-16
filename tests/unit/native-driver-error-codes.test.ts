/**
 * The native driver hands JavaScript a string. Every refusal it makes, and
 * every error of the database or the driver, reaches the caller as an atlas
 * class with its code, the native error kept as `cause`. Each case below
 * triggers the real failure through the driver.
 */

import { Exception } from "@c9up/flare";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
	type AsyncDatabaseConnection,
	createNapiConnection,
} from "../../src/adapters/NapiDbAdapter.js";
import { errors } from "../../src/index.js";
import { fromNativeError } from "../../src/utils/nativeErrors.js";

/** The rejection of `pending`, which the test expects to reject. */
async function rejection(pending: unknown): Promise<unknown> {
	try {
		await pending;
	} catch (error) {
		return error;
	}
	throw new Error("expected the call to reject");
}

describe("atlas > native driver errors > the database refuses a statement", () => {
	let conn: AsyncDatabaseConnection;

	beforeAll(async () => {
		conn = await createNapiConnection("sqlite::memory:", 1, 1);
		await conn.execute(
			"CREATE TABLE nd_users (id INTEGER PRIMARY KEY, email TEXT UNIQUE NOT NULL)",
		);
		await conn.execute("INSERT INTO nd_users (email) VALUES (?)", ["a@x.io"]);
	});

	afterAll(async () => {
		await conn.close();
	});

	it("a unique violation is E_ATLAS_QUERY_FAILED with the database's own code", async () => {
		const error = await rejection(
			conn.execute("INSERT INTO nd_users (email) VALUES (?)", ["a@x.io"]),
		);
		expect(error).toBeInstanceOf(errors.E_ATLAS_QUERY_FAILED);
		if (!(error instanceof errors.E_ATLAS_QUERY_FAILED)) return;
		expect(error.code).toBe("E_ATLAS_QUERY_FAILED");
		// SQLITE_CONSTRAINT_UNIQUE, the extended result code.
		expect(error.databaseCode).toBe("2067");
		expect(error.message).toMatch(
			/^Execute failed: .*UNIQUE constraint failed/,
		);
		expect(error.cause).toBeInstanceOf(Error);
	});

	it("a syntax error from a read is E_ATLAS_QUERY_FAILED too", async () => {
		const error = await rejection(conn.query("SELEC 1"));
		expect(error).toBeInstanceOf(errors.E_ATLAS_QUERY_FAILED);
		if (!(error instanceof errors.E_ATLAS_QUERY_FAILED)) return;
		expect(error.databaseCode).toBe("1");
		expect(error.message).toMatch(/^Query failed: /);
	});

	it("a batch that fails names the statement and keeps the code", async () => {
		const error = await rejection(
			conn.runInTransaction([
				{ sql: "INSERT INTO nd_users (email) VALUES (?)", params: ["b@x.io"] },
				{ sql: "INSERT INTO nd_users (email) VALUES (?)", params: ["a@x.io"] },
			]),
		);
		expect(error).toBeInstanceOf(errors.E_ATLAS_QUERY_FAILED);
		if (!(error instanceof errors.E_ATLAS_QUERY_FAILED)) return;
		expect(error.databaseCode).toBe("2067");
		expect(error.message).toMatch(
			/^Transaction aborted on 'INSERT INTO nd_users/,
		);
		const rows = await conn.query(
			"SELECT email FROM nd_users WHERE email = ?",
			["b@x.io"],
		);
		expect(rows).toEqual([]);
	});

	/** The connection's `transaction`, which the NAPI connection always has. */
	function transactionOf(
		connection: AsyncDatabaseConnection,
	): NonNullable<AsyncDatabaseConnection["transaction"]> {
		const { transaction } = connection;
		if (transaction === undefined) {
			throw new Error("expected the connection to open transactions");
		}
		return transaction;
	}

	it("a commit on a finished transaction is E_ATLAS_TRANSACTION_FINISHED", async () => {
		const trx = await transactionOf(conn)();
		await trx.commit();
		const error = await rejection(trx.commit());
		expect(error).toBeInstanceOf(errors.E_ATLAS_TRANSACTION_FINISHED);
		const query = await rejection(trx.query("SELECT 1"));
		expect(query).toBeInstanceOf(errors.E_ATLAS_TRANSACTION_FINISHED);
	});

	it("an unknown isolation level is E_ATLAS_INVALID_ISOLATION_LEVEL", async () => {
		const pending: unknown = Reflect.apply(transactionOf(conn), conn, [
			{ isolationLevel: "whenever" },
		]);
		const error = await rejection(pending);
		expect(error).toBeInstanceOf(errors.E_ATLAS_INVALID_ISOLATION_LEVEL);
	});
});

describe("atlas > native driver errors > connecting", () => {
	it("a pragma value the driver cannot apply is E_ATLAS_INVALID_PRAGMA", async () => {
		const error = await rejection(
			createNapiConnection("sqlite::memory:", 1, 1, {
				journal_mode: "sideways",
			}),
		);
		expect(error).toBeInstanceOf(errors.E_ATLAS_INVALID_PRAGMA);
		expect(error).toHaveProperty(
			"message",
			"Unsupported journal_mode value: sideways",
		);
	});

	it("a URL the driver cannot read is E_ATLAS_INVALID_CONNECTION_CONFIG", async () => {
		const error = await rejection(
			createNapiConnection("postgres://app:pw@db:notaport/app", 1, 1),
		);
		expect(error).toBeInstanceOf(errors.E_ATLAS_INVALID_CONNECTION_CONFIG);
		expect(error).toHaveProperty(
			"message",
			expect.stringMatching(/^Invalid PostgreSQL URL: /),
		);
	});

	it("a server that does not answer is E_ATLAS_CONNECTION_FAILED", async () => {
		const error = await rejection(
			createNapiConnection(
				"postgres://app:pw@127.0.0.1:1/app",
				1,
				1,
				undefined,
				{
					timeoutMs: 1000,
				},
			),
		);
		expect(error).toBeInstanceOf(errors.E_ATLAS_CONNECTION_FAILED);
		expect(error).toHaveProperty("cause", expect.any(Error));
	});
});

describe("atlas > native driver errors > the boundary", () => {
	it("moves the database code out of the message", () => {
		const native = new Error(
			"E_ATLAS_QUERY_FAILED: [23505] Query failed: duplicate key value",
		);
		const error = fromNativeError(native);
		expect(error).toBeInstanceOf(errors.E_ATLAS_QUERY_FAILED);
		if (!(error instanceof errors.E_ATLAS_QUERY_FAILED)) return;
		expect(error.databaseCode).toBe("23505");
		expect(error.message).toBe("Query failed: duplicate key value");
		expect(error.cause).toBe(native);
	});

	it("leaves databaseCode undefined when the database gave none", () => {
		const error = fromNativeError(
			new Error("E_ATLAS_QUERY_FAILED: Query failed: protocol error"),
		);
		expect(error).toBeInstanceOf(errors.E_ATLAS_QUERY_FAILED);
		expect(error).toHaveProperty("databaseCode", undefined);
		expect(error).toHaveProperty("message", "Query failed: protocol error");
	});

	it.each([
		["E_ATLAS_CONNECTION_FAILED", errors.E_ATLAS_CONNECTION_FAILED],
		[
			"E_ATLAS_INVALID_CONNECTION_CONFIG",
			errors.E_ATLAS_INVALID_CONNECTION_CONFIG,
		],
		["E_ATLAS_INVALID_PRAGMA", errors.E_ATLAS_INVALID_PRAGMA],
		["E_ATLAS_INVALID_BINDING", errors.E_ATLAS_INVALID_BINDING],
		["E_ATLAS_DECODE_FAILED", errors.E_ATLAS_DECODE_FAILED],
		["E_ATLAS_INVALID_ISOLATION_LEVEL", errors.E_ATLAS_INVALID_ISOLATION_LEVEL],
		["E_ATLAS_TRANSACTION_FINISHED", errors.E_ATLAS_TRANSACTION_FINISHED],
		["E_ATLAS_TRANSACTION_ABORTED", errors.E_ATLAS_TRANSACTION_ABORTED],
	])("%s becomes its class", (code, errorClass) => {
		const native = new Error(`${code}: the refusal`);
		const error = fromNativeError(native);
		expect(error).toBeInstanceOf(errorClass);
		expect(error).toHaveProperty("code", code);
		expect(error).toHaveProperty("message", "the refusal");
		expect(error).toHaveProperty("cause", native);
	});

	it("a native error with no code, or an unknown one, is E_ATLAS_INTERNAL", () => {
		for (const message of [
			"Failed to convert JavaScript value `Undefined` into rust type `String`",
			"E_SOMETHING_ELSE: not an atlas code",
		]) {
			const native = new Error(message);
			const error = fromNativeError(native);
			expect(error).toBeInstanceOf(errors.E_ATLAS_INTERNAL);
			expect(error).toHaveProperty("message", message);
			expect(error).toHaveProperty("cause", native);
		}
	});

	it("an error raised in JavaScript, not by the native side, passes through", () => {
		const typeError = new TypeError("Do not know how to serialize a BigInt");
		expect(fromNativeError(typeError)).toBe(typeError);
		const exception = new errors.E_ATLAS_EMPTY_TABLE(["users"]);
		expect(fromNativeError(exception)).toBe(exception);
		expect(exception).toBeInstanceOf(Exception);
	});
});
