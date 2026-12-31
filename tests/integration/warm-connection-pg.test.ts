/**
 * sqlx pings a connection before and after every statement, so a query made
 * three round trips. A connection used within the last second is now lent
 * again without a ping. These tests count the round trips on the wire and check
 * that a connection which may be dead or dirty is still tested.
 */
import net from "node:net";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
	type AsyncDatabaseConnection,
	createNapiConnection,
} from "../../src/adapters/NapiDbAdapter.js";
import { setAtlasDialect } from "../../src/query/native.js";

const url = process.env.ATLAS_TEST_PG_URL ?? "";
const APP = "atlas_warm_test";

const sleep = (ms: number): Promise<void> =>
	new Promise((resolve) => setTimeout(resolve, ms));

/** A TCP relay that counts the Sync messages (one per round trip) sent. */
async function countingRelay(target: URL) {
	let syncs = 0;
	const server = net.createServer((client) => {
		const upstream = net.connect(Number(target.port || 5432), target.hostname);
		let pending = Buffer.alloc(0);
		let started = false;
		client.on("data", (chunk) => {
			upstream.write(chunk);
			pending = Buffer.concat([pending, chunk]);
			for (;;) {
				// The startup message has no type byte.
				const head = started ? 1 : 0;
				if (pending.length < head + 4) return;
				const size = head + pending.readInt32BE(head);
				if (pending.length < size) return;
				if (started && pending[0] === "S".charCodeAt(0)) syncs++;
				started = true;
				pending = pending.subarray(size);
			}
		});
		upstream.on("data", (chunk) => client.write(chunk));
		const end = () => {
			client.destroy();
			upstream.destroy();
		};
		for (const socket of [client, upstream]) {
			socket.on("error", end);
			socket.on("close", end);
		}
	});
	await new Promise<void>((resolve) =>
		server.listen(0, "127.0.0.1", () => resolve()),
	);
	const address = server.address();
	if (address === null || typeof address === "string") {
		throw new Error("the relay has no port");
	}
	return {
		port: address.port,
		count: () => syncs,
		close: () => new Promise<void>((resolve) => server.close(() => resolve())),
	};
}

(url ? describe : describe.skip)("warm connections postgres", () => {
	let relay: Awaited<ReturnType<typeof countingRelay>>;
	let c: AsyncDatabaseConnection;
	let admin: AsyncDatabaseConnection;

	const one = () => c.query<{ n: number }>("SELECT $1::int4 AS n", [7]);
	const kill = () =>
		admin.query(
			"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = $1",
			[APP],
		);

	beforeAll(async () => {
		setAtlasDialect("postgres");
		relay = await countingRelay(new URL(url));
		const through = new URL(url);
		through.hostname = "127.0.0.1";
		through.port = String(relay.port);
		through.searchParams.set("application_name", APP);
		c = await createNapiConnection(through.toString(), 1, 1);
		admin = await createNapiConnection(url, 1, 1);
	});
	afterAll(async () => {
		await c?.close();
		await admin?.close();
		await relay?.close();
	});

	it("makes one round trip per repeated query", async () => {
		await one();
		await one();
		const before = relay.count();
		for (let i = 0; i < 20; i++) await one();
		expect(relay.count() - before).toBe(20);
	});

	it("replaces a connection that died while idle, without an error", async () => {
		await one();
		await sleep(2300);
		await kill();
		await sleep(50);
		expect(await one()).toEqual([{ n: 7 }]);
	});

	it("reports a connection that died between two close queries once", async () => {
		await one();
		await kill();
		await sleep(50);
		await expect(one()).rejects.toThrow();
		expect(await one()).toEqual([{ n: 7 }]);
	});

	it("goes on after a statement the server refused", async () => {
		await expect(c.query("SELECT 1 / $1::int4", [0])).rejects.toThrow(
			/division by zero/,
		);
		expect(await one()).toEqual([{ n: 7 }]);
	});
});
