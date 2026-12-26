/** Concurrent SQLite transactions wait for their turn instead of failing. */

import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { createNapiConnection } from "../../src/index.js";

type Db = Awaited<ReturnType<typeof createNapiConnection>>;

describe("atlas > integration > sqlite transaction contention", () => {
	let dir: string;
	let db: Db;

	const open = (pragmas: Record<string, string | number>): Promise<Db> =>
		createNapiConnection(`sqlite://${join(dir, "app.db")}`, 1, 10, pragmas);

	beforeEach(async () => {
		dir = mkdtempSync(join(tmpdir(), "atlas-contention-"));
		db = await open({ journal_mode: "WAL", busy_timeout: 20000 });
		await db.execute(
			"CREATE TABLE counter (id INTEGER PRIMARY KEY, n INTEGER)",
		);
		await db.execute("INSERT INTO counter VALUES (1, 0)");
	});
	afterEach(async () => {
		await db.close();
		rmSync(dir, { recursive: true, force: true });
	});

	it("commits every read-then-write transaction", async () => {
		const worker = async (): Promise<void> => {
			for (let i = 0; i < 10; i++) {
				await db.transaction?.(async (trx) => {
					const [row] = await trx.query<{ n: number }>(
						"SELECT n FROM counter WHERE id = 1",
					);
					await trx.execute("UPDATE counter SET n = ? WHERE id = 1", [
						Number(row?.n) + 1,
					]);
				});
			}
		};
		const results = await Promise.allSettled(
			Array.from({ length: 20 }, worker),
		);
		expect(results.filter((r) => r.status === "rejected")).toEqual([]);
		const [row] = await db.query<{ n: number }>("SELECT n FROM counter");
		expect(Number(row?.n)).toBe(200);
	}, 30_000);

	it("still opens a transaction on a connection that may only read", async () => {
		const reader = await open({ query_only: "ON" });
		try {
			const rows = await reader.transaction?.((trx) =>
				trx.query<{ n: number }>("SELECT n FROM counter"),
			);
			expect(rows).toHaveLength(1);
		} finally {
			await reader.close();
		}
	});
});
