/**
 * atlas through BlackGate, the PostgreSQL proxy that requires a client
 * certificate (mTLS) and encrypts configured columns.
 *
 * A manual bench, not part of the regular run: no CI job stands the proxy
 * up, so vitest.config.ts leaves this file out unless
 * ATLAS_TEST_BLACKGATE_URL is set — it never counts as a skipped suite that
 * reads as coverage. Set the two URLs below and run
 * `npx vitest run tests/integration/blackgate.test.ts`:
 *
 *   ATLAS_TEST_BLACKGATE_URL     through the proxy, sslmode=verify-full with
 *                                sslrootcert, sslcert and sslkey
 *   ATLAS_TEST_BLACKGATE_PG_URL  the PostgreSQL behind it, direct, to see what
 *                                is stored
 *
 * The proxy must encrypt `users.email` (deterministic) and `users.ssn`
 * (randomized), on a table `users (id serial, name text, email text, ssn text)`.
 * ATLAS_TEST_BLACKGATE_POOL_SIZE, when given, is the proxy's `pool_size`.
 *
 * The bench is BlackGate's own docker-compose stack (PostgreSQL, key vault,
 * proxy), run from a copy of its repository; the recipe is in the Workstream
 * process note `tester-atlas-a-travers-blackgate`.
 */
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
	type AsyncDatabaseConnection,
	createNapiConnection,
} from "../../src/adapters/NapiDbAdapter.js";
import { errors } from "../../src/index.js";

const PROXY_URL = process.env.ATLAS_TEST_BLACKGATE_URL ?? "";
const BACKEND_URL = process.env.ATLAS_TEST_BLACKGATE_PG_URL ?? "";
const POOL_SIZE = Number(process.env.ATLAS_TEST_BLACKGATE_POOL_SIZE ?? "0");

/** The proxy URL with some of its query parameters replaced or removed. */
function variant(changes: Record<string, string | null>): string {
	const target = new URL(PROXY_URL);
	for (const [key, value] of Object.entries(changes)) {
		if (value === null) target.searchParams.delete(key);
		else target.searchParams.set(key, value);
	}
	return target.toString();
}

async function failure(target: string, poolSize = 1) {
	return (await refusal(target, poolSize)).message;
}

/** The error a connection attempt to `target` fails with. */
async function refusal(target: string, poolSize = 1): Promise<Error> {
	const error = await createNapiConnection(
		target,
		poolSize,
		poolSize,
		undefined,
		{
			timeoutMs: 8000,
		},
	).catch((e: unknown) => e);
	if (!(error instanceof Error)) {
		throw new Error("the connection was expected to fail");
	}
	return error;
}

describe("atlas > through BlackGate", () => {
	let proxy: AsyncDatabaseConnection;
	let backend: AsyncDatabaseConnection;

	beforeAll(async () => {
		if (!PROXY_URL || !BACKEND_URL) {
			throw new Error(
				"the BlackGate bench needs ATLAS_TEST_BLACKGATE_URL and ATLAS_TEST_BLACKGATE_PG_URL",
			);
		}
		proxy = await createNapiConnection(PROXY_URL, 1, 2);
		backend = await createNapiConnection(BACKEND_URL, 1, 1);
		await backend.execute("DELETE FROM users", []);
	});

	afterAll(async () => {
		await backend?.execute("DELETE FROM users", []);
		await proxy?.close();
		await backend?.close();
	});

	it("connects with the client certificate and authenticates to PostgreSQL", async () => {
		const rows = await proxy.query("SELECT current_user AS who", []);
		expect(rows).toEqual([{ who: "app" }]);
	});

	it("writes and reads encrypted columns in plaintext, stored encrypted", async () => {
		await proxy.execute(
			"INSERT INTO users (name, email, ssn) VALUES ($1, $2, $3)",
			["Ada", "ada@example.com", "756.1234.5678.97"],
		);

		const through = await proxy.query(
			"SELECT name, email, ssn FROM users WHERE email = $1",
			["ada@example.com"],
		);
		expect(through).toEqual([
			{ name: "Ada", email: "ada@example.com", ssn: "756.1234.5678.97" },
		]);

		const stored = await backend.query(
			"SELECT name, email, ssn FROM users WHERE name = $1",
			["Ada"],
		);
		expect(stored).toHaveLength(1);
		expect(stored[0]?.name).toBe("Ada");
		expect(stored[0]?.email).not.toBe("ada@example.com");
		expect(String(stored[0]?.email)).not.toContain("ada@");
		expect(stored[0]?.ssn).not.toBe("756.1234.5678.97");
	});

	it("authenticates with SCRAM through the proxy, without channel binding", async () => {
		// The proxy ends TLS, so SCRAM-SHA-256-PLUS cannot work through it and
		// BlackGate refuses it outright. sqlx sends the GS2 header `n,,` (no
		// channel binding), so plain SCRAM goes through with no
		// `channel_binding=disable` in the URL.
		expect(new URL(PROXY_URL).searchParams.has("channel_binding")).toBe(false);
		const rows = await proxy.query("SELECT system_user AS auth", []);
		expect(rows).toEqual([{ auth: "scram-sha-256:app" }]);
	});

	it("sends parameters and reads results in binary through the proxy", async () => {
		await proxy.execute(
			"INSERT INTO users (name, email, ssn) VALUES ($1, $2, $3)",
			["Grace", "grace@example.com", "756.0000.0000.01"],
		);
		const [found] = await proxy.query<{ id: number }>(
			"SELECT id FROM users WHERE email = $1",
			["grace@example.com"],
		);
		expect(typeof found?.id).toBe("number");
		const rows = await proxy.query(
			"SELECT id, name, email, ssn FROM users WHERE id = $1",
			[found?.id],
		);
		expect(rows).toEqual([
			{
				id: found?.id,
				name: "Grace",
				email: "grace@example.com",
				ssn: "756.0000.0000.01",
			},
		]);
	});

	it("refuses a binary parameter that is not text-typed for an encrypted column", async () => {
		// atlas prepares statements untyped: PostgreSQL then declares a
		// parameter aimed at a text column as `text`, whose binary form is the
		// string itself, and BlackGate encrypts it. A parameter declared with
		// another type (here `bytea`, the type of a Buffer) cannot be read as
		// that text: BlackGate refuses it instead of encrypting raw bytes.
		const error = await proxy
			.execute("INSERT INTO users (name, email) VALUES ($1, $2::bytea)", [
				"Bytes",
				Buffer.from("bytes@example.com"),
			])
			.catch((e: unknown) => e);
		expect(error).toBeInstanceOf(errors.E_ATLAS_QUERY_FAILED);
		expect((error as errors.E_ATLAS_QUERY_FAILED).databaseCode).toBe("0A000");
		expect((error as Error).message).toContain("must be sent in text format");
		const stored = await backend.query(
			"SELECT count(*)::int AS n FROM users WHERE name = $1",
			["Bytes"],
		);
		expect(stored).toEqual([{ n: 0 }]);
		// The session stays usable after the refusal.
		expect(await proxy.query("SELECT 1 AS one", [])).toEqual([{ one: 1 }]);
	});

	it("refuses what an encrypted table cannot answer: LIKE, INSERT without a column list", async () => {
		const like = await proxy
			.query("SELECT id FROM users WHERE email LIKE $1", ["ada%"])
			.catch((e: unknown) => e);
		expect(like).toBeInstanceOf(errors.E_ATLAS_QUERY_FAILED);
		expect((like as Error).message).toContain("pattern matching");

		const insert = await proxy
			.execute("INSERT INTO users VALUES (DEFAULT, $1, $2)", [
				"NoColumns",
				"nocolumns@example.com",
			])
			.catch((e: unknown) => e);
		expect(insert).toBeInstanceOf(errors.E_ATLAS_QUERY_FAILED);
		expect((insert as Error).message).toContain("explicit column list");
	});

	it("is refused without a client certificate, during the TLS handshake", async () => {
		// The proxy requires the certificate in the handshake itself, before
		// any PostgreSQL message: the refusal is the TLS alert
		// `certificate_required`, and no SQLSTATE can exist at that point.
		expect(await failure(variant({ sslcert: null, sslkey: null }))).toMatch(
			/CertificateRequired|certificate required/i,
		);
	});

	it("is refused in plaintext with SQLSTATE 28000", async () => {
		const error = await refusal(
			variant({
				sslmode: "disable",
				sslrootcert: null,
				sslcert: null,
				sslkey: null,
			}),
		);
		expect(error).toBeInstanceOf(errors.E_ATLAS_QUERY_FAILED);
		expect((error as errors.E_ATLAS_QUERY_FAILED).databaseCode).toBe("28000");
		expect(error.message).toContain("requires TLS with a client certificate");
	});

	it.skipIf(!POOL_SIZE)(
		"says the proxy is at its limit when the pool asks for more sessions",
		async () => {
			// Every session of the pool holds one PostgreSQL session behind the
			// proxy, which does not share them: one more than `pool_size` waits,
			// then is refused. The pool keeps retrying that refusal and reports a
			// timeout, so the message has to name the limit itself.
			const message = await failure(PROXY_URL, POOL_SIZE + 1);
			expect(message).toContain(`its ${POOL_SIZE + 1} connection(s)`);
			expect(message).toContain("connection limit");
		},
		30_000,
	);
});
