/**
 * The outbox store and the delivery guard against a REAL PostgreSQL, gated on
 * ATLAS_TEST_PG_URL. The tables come from the migration `make:outbox-migration`
 * writes, run by the migration runner.
 *
 * ream's relay is not imported (atlas's CI installs ream from npm): `deliver`
 * below follows the steps ream's `Outbox` takes for one row, which is all the
 * store and the guard ever see.
 *
 *   ATLAS_TEST_PG_URL=postgres://postgres:secret@localhost:5432/postgres \
 *     pnpm test tests/integration/outbox-pg.test.ts
 */
import * as fsp from "node:fs/promises";
import * as os from "node:os";
import * as path from "node:path";
import { pathToFileURL } from "node:url";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import {
	type AsyncDatabaseConnection,
	createNapiConnection,
} from "../../src/adapters/NapiDbAdapter.js";
import {
	deliveryGuards,
	type OutboxEnvelope,
	outboxMigrationSource,
	outboxStores,
	PostgresDeliveryGuard,
	PostgresOutboxStore,
} from "../../src/outbox/index.js";
import { setAtlasDialect } from "../../src/query/native.js";
import { MigrationRunner } from "../../src/schema/MigrationRunner.js";
import { clearDb, setDb } from "../../src/services/db.js";
import { transaction } from "../../src/Transaction.js";

const PG_URL = process.env.ATLAS_TEST_PG_URL ?? "";
const describePg = PG_URL ? describe : describe.skip;

const OUTBOX = "it_outbox";
const DELIVERIES = "it_event_deliveries";
const MIGRATIONS = "it_outbox_migrations";

const MIGRATION_SRC = pathToFileURL(
	path.resolve(__dirname, "../../src/schema/Migration.ts"),
).href;

let sequence = 0;
function envelope(type = "task.completed"): OutboxEnvelope {
	sequence += 1;
	return {
		type,
		eventId: `${process.pid}-${Date.now()}-${sequence}`,
		data: { taskId: sequence, note: 'l\'été é "quoted"' },
		occurredAt: new Date().toISOString(),
		correlationId: "req-1",
	};
}

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

describePg("atlas > outbox (real Postgres)", () => {
	let conn: AsyncDatabaseConnection;
	let tmpDir: string;
	let runner: MigrationRunner;
	let store: PostgresOutboxStore;
	let guard: PostgresDeliveryGuard;
	let tenant: string | null = null;

	beforeAll(async () => {
		setAtlasDialect("postgres");
		conn = await createNapiConnection(PG_URL, 1, 6);
		await conn.execute(
			`DROP TABLE IF EXISTS ${DELIVERIES}, ${OUTBOX}, ${MIGRATIONS}`,
			[],
		);
		tmpDir = await fsp.mkdtemp(path.join(os.tmpdir(), "atlas-outbox-pg-"));
		await fsp.writeFile(
			path.join(tmpDir, "001_create_outbox_tables.ts"),
			outboxMigrationSource({
				tenant: true,
				outboxTable: OUTBOX,
				deliveriesTable: DELIVERIES,
			}).replace("'@c9up/atlas'", `'${MIGRATION_SRC}'`),
		);
		runner = new MigrationRunner(conn, {
			migrationsDir: tmpDir,
			dialect: "postgres",
			tableName: MIGRATIONS,
		});
		expect(await runner.migrate()).toEqual(["001_create_outbox_tables"]);
		store = new PostgresOutboxStore({
			connection: conn,
			tableName: OUTBOX,
			tenant: () => tenant,
		});
		guard = new PostgresDeliveryGuard({
			connection: conn,
			tableName: DELIVERIES,
		});
	});

	afterAll(async () => {
		if (conn !== undefined) {
			await conn.execute(
				`DROP TABLE IF EXISTS ${DELIVERIES}, ${OUTBOX}, ${MIGRATIONS}`,
				[],
			);
			await conn.close();
		}
		if (tmpDir !== undefined)
			await fsp.rm(tmpDir, { recursive: true, force: true });
	});

	beforeEach(async () => {
		tenant = null;
		await conn.execute(`DELETE FROM ${OUTBOX}`, []);
		await conn.execute(`DELETE FROM ${DELIVERIES}`, []);
	});

	async function rowsOf(table: string): Promise<Record<string, unknown>[]> {
		return conn.query(`SELECT * FROM ${table} ORDER BY 1`, []);
	}

	describe("store", () => {
		it("writes the rows with the transaction and runs the fast path only after the commit", async () => {
			const event = envelope();
			const order: string[] = [];
			await transaction(conn, async (trx) => {
				expect(store.isTransaction(trx)).toBe(true);
				await store.enqueue(trx, [{ envelope: event, delayMs: 30_000 }]);
				store.afterCommit(trx, () => order.push("fast path"));
				// Another connection does not see the row before the commit.
				expect(await rowsOf(OUTBOX)).toEqual([]);
				order.push("body done");
			});
			expect(order).toEqual(["body done", "fast path"]);

			const [row] = await rowsOf(OUTBOX);
			expect(row).toMatchObject({
				event_id: event.eventId,
				type: "task.completed",
				attempts: 0,
				buried_at: null,
				tenant_id: null,
			});
			// Stored as jsonb, read back as the same envelope.
			expect(row?.envelope).toEqual(event);
		});

		it("leaves nothing, and never runs the fast path, after a rollback", async () => {
			let ran = false;
			await expect(
				transaction(conn, async (trx) => {
					await store.enqueue(trx, [{ envelope: envelope(), delayMs: 0 }]);
					store.afterCommit(trx, () => {
						ran = true;
					});
					throw new Error("the change failed");
				}),
			).rejects.toThrow("the change failed");
			expect(ran).toBe(false);
			expect(await rowsOf(OUTBOX)).toEqual([]);
		});

		it("drops the rows of a savepoint rolled back inside a committed transaction", async () => {
			const kept = envelope();
			let fired = 0;
			await transaction(conn, async (trx) => {
				await store.enqueue(trx, [{ envelope: kept, delayMs: 0 }]);
				await trx
					.transaction(async (sp) => {
						await store.enqueue(sp, [{ envelope: envelope(), delayMs: 0 }]);
						store.afterCommit(sp, () => {
							fired += 1;
						});
						throw new Error("inner step failed");
					})
					.catch(() => {});
			});
			const rows = await rowsOf(OUTBOX);
			expect(rows.map((r) => r.event_id)).toEqual([kept.eventId]);
			expect(fired).toBe(0);
		});

		it("refuses a finished transaction", async () => {
			let finished: unknown;
			await transaction(conn, async (trx) => {
				finished = trx;
			});
			expect(store.isTransaction(finished)).toBe(false);
		});

		it("writes the tenant read when the event is recorded", async () => {
			tenant = "acme";
			await transaction(conn, (trx) =>
				store.enqueue(trx, [{ envelope: envelope(), delayMs: 0 }]),
			);
			const [row] = await rowsOf(OUTBOX);
			expect(row?.tenant_id).toBe("acme");
		});

		it("keeps an event id already waiting as it is", async () => {
			const event = envelope();
			await transaction(conn, (trx) =>
				store.enqueue(trx, [{ envelope: event, delayMs: 0 }]),
			);
			await transaction(conn, (trx) =>
				store.enqueue(trx, [
					{ envelope: { ...event, data: { other: true } }, delayMs: 0 },
				]),
			);
			const rows = await rowsOf(OUTBOX);
			expect(rows).toHaveLength(1);
			expect(rows[0]?.envelope).toEqual(event);
		});

		it("takes only due rows, by the database clock, and leases them", async () => {
			const later = envelope();
			const due = envelope();
			await transaction(conn, (trx) =>
				store.enqueue(trx, [
					{ envelope: later, delayMs: 60_000 },
					{ envelope: due, delayMs: 0 },
				]),
			);

			const claimed = await store.claim(10, 60_000);
			expect(claimed.map((r) => r.envelope)).toEqual([due]);
			expect(claimed[0]?.attempts).toBe(0);
			// Leased: due again only after the lease.
			expect(await store.claim(10, 60_000)).toEqual([]);
			const lease = await conn.query<{ ahead: boolean }>(
				`SELECT available_at > now() + interval '59 seconds' AS ahead FROM ${OUTBOX} WHERE event_id = $1::varchar`,
				[due.eventId],
			);
			expect(lease[0]?.ahead).toBe(true);
		});

		it("gives a row back once the lease of an instance that died runs out", async () => {
			await transaction(conn, (trx) =>
				store.enqueue(trx, [{ envelope: envelope(), delayMs: 0 }]),
			);
			expect(await store.claim(10, 50)).toHaveLength(1);
			expect(await store.claim(10, 50)).toHaveLength(0);
			await sleep(80);
			expect(await store.claim(10, 50)).toHaveLength(1);
		});

		it("reschedules, buries, lists, revives and purges", async () => {
			const event = envelope();
			await transaction(conn, (trx) =>
				store.enqueue(trx, [{ envelope: event, delayMs: 0 }]),
			);
			await store.reschedule(event.eventId, {
				delayMs: 0,
				attempts: 1,
				lastError: "scoring: down",
			});
			// lastError left out keeps the previous one.
			await store.reschedule(event.eventId, { delayMs: 0, attempts: 2 });
			const [retried] = await store.claim(10, 60_000);
			expect(retried).toMatchObject({
				attempts: 2,
				lastError: "scoring: down",
			});

			tenant = null;
			await store.bury(event.eventId, {
				attempts: 3,
				lastError: "scoring: still down",
			});
			expect(await store.claim(10, 0)).toEqual([]);
			// A buried row is not moved by a late reschedule.
			await store.reschedule(event.eventId, { delayMs: 0, attempts: 9 });
			const [letter] = await store.deadLetters(10);
			expect(letter).toMatchObject({
				envelope: event,
				attempts: 3,
				lastError: "scoring: still down",
			});
			expect(letter?.buriedAt).toBeInstanceOf(Date);

			expect(await store.revive(event.eventId)).toBe(true);
			expect(await store.revive(event.eventId)).toBe(false);
			const [revived] = await store.claim(10, 60_000);
			expect(revived?.attempts).toBe(0);

			await store.bury(event.eventId, { attempts: 1, lastError: "x" });
			expect(await store.purgeDeadLetters(60_000)).toBe(0);
			await sleep(20);
			expect(await store.purgeDeadLetters(10)).toBe(1);
			expect(await rowsOf(OUTBOX)).toEqual([]);
		});

		it("buries a row whose stored envelope was damaged instead of failing every round", async () => {
			const event = envelope();
			await transaction(conn, (trx) =>
				store.enqueue(trx, [{ envelope: event, delayMs: 0 }]),
			);
			await conn.execute(
				`UPDATE ${OUTBOX} SET envelope = '{"type": 1}'::jsonb WHERE event_id = $1::varchar`,
				[event.eventId],
			);
			expect(await store.claim(10, 60_000)).toEqual([]);
			const [row] = await rowsOf(OUTBOX);
			expect(row?.buried_at).not.toBeNull();
			expect(row?.last_error).toBe(
				"the stored envelope is not an event envelope",
			);
		});
	});

	describe("guard", () => {
		it("leases, then marks done, then answers done", async () => {
			expect(await guard.claim("audit", "e1", 60_000)).toBe("claimed");
			expect(await guard.claim("audit", "e1", 60_000)).toBe("busy");
			// Another subscriber of the same event has its own key.
			expect(await guard.claim("scoring", "e1", 60_000)).toBe("claimed");
			await guard.commit("audit", "e1");
			expect(await guard.claim("audit", "e1", 60_000)).toBe("done");
		});

		it("frees the key after a failure, and takes over an expired lease", async () => {
			expect(await guard.claim("audit", "e1", 60_000)).toBe("claimed");
			await guard.release("audit", "e1");
			expect(await guard.claim("audit", "e1", 50)).toBe("claimed");
			expect(await guard.claim("audit", "e1", 50)).toBe("busy");
			await sleep(80);
			expect(await guard.claim("audit", "e1", 50)).toBe("claimed");
		});

		it("never releases a key already done", async () => {
			await guard.claim("audit", "e1", 60_000);
			await guard.commit("audit", "e1");
			await guard.release("audit", "e1");
			expect(await guard.claim("audit", "e1", 60_000)).toBe("done");
		});

		it("prunes done keys and dead leases older than the retention", async () => {
			await guard.claim("audit", "old", 1);
			await guard.commit("audit", "old");
			await guard.claim("audit", "dead-lease", 1);
			await guard.claim("audit", "live-lease", 60_000);
			// The retention leaves "fresh" half a second to be pruned in: with a
			// few milliseconds, a busy machine let it expire too.
			await sleep(600);
			await guard.claim("audit", "fresh", 60_000);
			await guard.commit("audit", "fresh");

			expect(await guard.prune(500)).toBe(2);
			expect(await guard.claim("audit", "old", 60_000)).toBe("claimed");
			expect(await guard.claim("audit", "fresh", 60_000)).toBe("done");
			expect(await guard.claim("audit", "live-lease", 60_000)).toBe("busy");
		});

		it("hands a key to exactly one of many concurrent claims across connections", async () => {
			const other = await createNapiConnection(PG_URL, 1, 6);
			try {
				const guards = [
					guard,
					new PostgresDeliveryGuard({
						connection: other,
						tableName: DELIVERIES,
					}),
				];
				for (let round = 0; round < 5; round++) {
					const answers = await Promise.all(
						Array.from({ length: 12 }, (_, i) =>
							(guards[i % 2] ?? guard).claim("audit", `race-${round}`, 60_000),
						),
					);
					expect(answers.filter((a) => a === "claimed")).toHaveLength(1);
					expect(answers.filter((a) => a === "busy")).toHaveLength(11);
				}
			} finally {
				await other.close();
			}
		});
	});

	describe("guard: done mark in the subscriber's transaction", () => {
		it("writes the mark with the transaction: invisible until it commits", async () => {
			await guard.claim("audit", "e1", 60_000);
			await transaction(conn, async (trx) => {
				expect(guard.isTransaction(trx)).toBe(true);
				expect(await guard.commitIn(trx, "audit", "e1")).toBe("marked");
				expect(await guard.isDone("audit", "e1")).toBe(false);
			});
			expect(await guard.isDone("audit", "e1")).toBe(true);
			expect(await guard.claim("audit", "e1", 60_000)).toBe("done");
		});

		it("marks a key that was never claimed", async () => {
			await transaction(conn, async (trx) => {
				expect(await guard.commitIn(trx, "audit", "fresh")).toBe("marked");
			});
			expect(await guard.claim("audit", "fresh", 60_000)).toBe("done");
		});

		it("loses the mark with the transaction's rollback, and keeps the lease", async () => {
			await guard.claim("audit", "e1", 60_000);
			await expect(
				transaction(conn, async (trx) => {
					await guard.commitIn(trx, "audit", "e1");
					throw new Error("subscriber failed");
				}),
			).rejects.toThrow("subscriber failed");
			expect(await guard.isDone("audit", "e1")).toBe(false);
			expect(await guard.claim("audit", "e1", 60_000)).toBe("busy");
			await guard.release("audit", "e1");
			expect(await guard.claim("audit", "e1", 60_000)).toBe("claimed");
		});

		it("answers done to a key already done, and writes nothing", async () => {
			await guard.claim("audit", "e1", 60_000);
			await guard.commit("audit", "e1");
			const [before] = await rowsOf(DELIVERIES);
			await transaction(conn, async (trx) => {
				expect(await guard.commitIn(trx, "audit", "e1")).toBe("done");
			});
			const [after] = await rowsOf(DELIVERIES);
			expect(after?.done_at).toEqual(before?.done_at);
		});

		it("recognises only an open Postgres transaction", async () => {
			let finished: unknown;
			await transaction(conn, async (trx) => {
				finished = trx;
			});
			expect(guard.isTransaction(finished)).toBe(false);
			expect(guard.isTransaction(conn)).toBe(false);
			expect(
				guard.isTransaction({ isCompleted: false, dialect: "postgres" }),
			).toBe(false);
			expect(guard.isTransaction(null)).toBe(false);
		});

		/**
		 * Two deliveries of one key, both past an expired lease, each marking in
		 * its own transaction on its own connection. The second mark waits for
		 * the first transaction's row lock, then reads its outcome.
		 */
		async function race(
			firstOutcome: "commit" | "rollback",
		): Promise<{ second: string; done: boolean }> {
			const other = await createNapiConnection(PG_URL, 1, 6);
			const otherGuard = new PostgresDeliveryGuard({
				connection: other,
				tableName: DELIVERIES,
			});
			try {
				let marked: () => void = () => {};
				const firstMarked = new Promise<void>((resolve) => {
					marked = resolve;
				});
				let finish: () => void = () => {};
				const firstMayFinish = new Promise<void>((resolve) => {
					finish = resolve;
				});
				const first = transaction(conn, async (trx) => {
					expect(await guard.commitIn(trx, "audit", "race")).toBe("marked");
					marked();
					await firstMayFinish;
					if (firstOutcome === "rollback") throw new Error("first rolled back");
				}).catch((error: unknown) => {
					if (
						!(error instanceof Error) ||
						error.message !== "first rolled back"
					) {
						throw error;
					}
				});
				await firstMarked;
				let secondSettled = false;
				const second = transaction(other, async (trx) => {
					const answer = await otherGuard.commitIn(trx, "audit", "race");
					secondSettled = true;
					return answer;
				});
				// The second mark is held on the first transaction's row lock.
				await sleep(150);
				expect(secondSettled).toBe(false);
				finish();
				await first;
				const answer = await second;
				return { second: answer, done: await guard.isDone("audit", "race") };
			} finally {
				await other.close();
			}
		}

		it("makes the second of two racing marks wait, then answer done once the first commits", async () => {
			await guard.claim("audit", "race", 1);
			await sleep(20);
			expect(await race("commit")).toEqual({ second: "done", done: true });
		});

		it("lets the second of two racing marks win when the first rolls back", async () => {
			await guard.claim("audit", "race", 1);
			await sleep(20);
			expect(await race("rollback")).toEqual({ second: "marked", done: true });
		});
	});

	describe("two relays", () => {
		const SUBSCRIBERS = ["audit", "scoring", "mailer"];

		/** What ream's Outbox does with one claimed row. */
		async function deliver(
			relay: { store: PostgresOutboxStore; guard: PostgresDeliveryGuard },
			event: OutboxEnvelope,
			served: string[],
		): Promise<void> {
			const answers = await Promise.all(
				SUBSCRIBERS.map(async (subscriber) => {
					const claim = await relay.guard.claim(
						subscriber,
						event.eventId,
						60_000,
					);
					if (claim !== "claimed") return claim;
					served.push(`${subscriber}:${event.eventId}`);
					await sleep(Math.random() * 5);
					await relay.guard.commit(subscriber, event.eventId);
					return claim;
				}),
			);
			if (answers.every((a) => a !== "busy")) {
				await relay.store.remove(event.eventId);
			} else {
				await relay.store.reschedule(event.eventId, {
					delayMs: 0,
					attempts: 0,
				});
			}
		}

		it("share the rows and never serve a subscriber twice, fast path included", async () => {
			const other = await createNapiConnection(PG_URL, 1, 6);
			try {
				const relays = [
					{ store, guard },
					{
						store: new PostgresOutboxStore({
							connection: other,
							tableName: OUTBOX,
						}),
						guard: new PostgresDeliveryGuard({
							connection: other,
							tableName: DELIVERIES,
						}),
					},
				];
				const events = Array.from({ length: 40 }, () => envelope());
				const served: string[] = [];
				const fastPaths: Promise<void>[] = [];
				// Recorded due at once, so the relays race the fast path for every row.
				await transaction(conn, async (trx) => {
					await store.enqueue(
						trx,
						events.map((e) => ({ envelope: e, delayMs: 0 })),
					);
					store.afterCommit(trx, () => {
						for (const e of events.slice(0, 20)) {
							fastPaths.push(deliver(relays[0] ?? { store, guard }, e, served));
						}
					});
				});

				const loop = async (relay: (typeof relays)[number]) => {
					for (let idle = 0; idle < 3; ) {
						const rows = await relay.store.claim(5, 60_000);
						if (rows.length === 0) {
							idle += 1;
							await sleep(10);
							continue;
						}
						idle = 0;
						await Promise.all(
							rows.map((r) => deliver(relay, r.envelope, served)),
						);
					}
				};
				await Promise.all([...relays.map(loop), ...fastPaths]);
				await Promise.all(relays.map(loop));

				const expected = events.flatMap((e) =>
					SUBSCRIBERS.map((s) => `${s}:${e.eventId}`),
				);
				expect(served.length).toBe(expected.length);
				expect([...served].sort()).toEqual([...expected].sort());
				expect(await rowsOf(OUTBOX)).toEqual([]);
			} finally {
				await other.close();
			}
		});
	});

	describe("config helpers", () => {
		it("build the store and the guard on the connection atlas opened", async () => {
			setDb(conn);
			try {
				const builtStore = outboxStores.database({ tableName: OUTBOX })();
				const builtGuard = deliveryGuards.database({ tableName: DELIVERIES })();
				const event = envelope();
				await transaction(conn, (trx) =>
					builtStore.enqueue(trx, [{ envelope: event, delayMs: 0 }]),
				);
				expect((await builtStore.claim(1, 60_000))[0]?.envelope).toEqual(event);
				expect(await builtGuard.claim("audit", event.eventId, 60_000)).toBe(
					"claimed",
				);
			} finally {
				clearDb(conn);
			}
		});

		it("name the connection that is not open", () => {
			expect(() => outboxStores.database({ connectionName: "nope" })()).toThrow(
				expect.objectContaining({ code: "E_ATLAS_CONNECTION_UNAVAILABLE" }),
			);
		});
	});
});
