import "reflect-metadata";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
	type AsyncDatabaseConnection,
	createNapiConnection,
} from "../../src/adapters/NapiDbAdapter.js";
import {
	BaseModel,
	Column,
	Entity,
	PrimaryKey,
	transaction,
} from "../../src/index.js";
import { clearDb, setDb } from "../../src/services/db.js";

/** The first row of a result the query is expected to return at least one of. */
function first<T>(rows: readonly T[]): T {
	const [row] = rows;
	if (row === undefined) throw new Error("expected at least one row");
	return row;
}

// No @Entity — the table name is inferred from the class name (Widget → widgets).
class Widget extends BaseModel {
	@PrimaryKey() declare id: string;
	@Column() declare name: string;
	@Column() declare kind: string;
}

// Inherits Widget's columns but maps a table of its own.
class Gadget extends Widget {
	static override table = "gadgets";
}

// Neither @Entity nor a static table: its table comes from its own class name.
class Gizmo extends Widget {}

@Entity("parts")
class Part extends BaseModel {
	@PrimaryKey() declare id: string;
	@Column() declare name: string;
}

// Its parent's @Entity table is not inherited either.
class Spare extends Part {}

let conn: AsyncDatabaseConnection;

beforeAll(async () => {
	conn = await createNapiConnection("sqlite::memory:", 1, 1);
	await conn.execute(
		"CREATE TABLE widgets (id TEXT PRIMARY KEY, name TEXT, kind TEXT)",
	);
	for (const table of ["gadgets", "gizmos"]) {
		await conn.execute(
			`CREATE TABLE ${table} (id TEXT PRIMARY KEY, name TEXT, kind TEXT)`,
		);
	}
	for (const table of ["parts", "spares"]) {
		await conn.execute(
			`CREATE TABLE ${table} (id TEXT PRIMARY KEY, name TEXT)`,
		);
	}
	setDb(conn);
});

afterAll(async () => {
	clearDb(conn);
	await conn?.close();
});

describe("atlas > BaseModel (Active Record façade, sqlite)", () => {
	it("create() persists + static find() reads it back (table inferred, no @Entity)", async () => {
		const w = await Widget.create({ id: "1", name: "hammer", kind: "tool" });
		expect(w.$isPersisted).toBe(true);
		expect(w.$isLocal).toBe(true);

		const found = await Widget.find("1");
		expect(found?.name).toBe("hammer");
		expect(found?.$isLocal).toBe(false);

		const byKind = await Widget.findBy({ kind: "tool" });
		expect(byKind?.id).toBe("1");
	});

	it("instance save() updates dirty columns", async () => {
		const w = await Widget.find("1");
		if (!w) throw new Error("expected row");
		w.name = "mallet";
		await w.save();
		expect((await Widget.find("1"))?.name).toBe("mallet");
	});

	it("instance delete() sets $isDeleted and removes the row", async () => {
		const w = await Widget.find("1");
		if (!w) throw new Error("expected row");
		await w.delete();
		expect(w.$isDeleted).toBe(true);
		expect(await Widget.find("1")).toBeNull();
	});

	it("all() / first() / query() on the model class", async () => {
		await Widget.create({ id: "2", name: "a", kind: "x" });
		await Widget.create({ id: "3", name: "b", kind: "x" });
		expect((await Widget.all()).length).toBe(2);
		expect(await Widget.first()).not.toBeNull();
		const xs = await Widget.query().where("kind", "x").exec();
		expect(xs.length).toBe(2);
	});

	it("a partial select() auto-includes the PK so the entity save()s as an UPDATE", async () => {
		await Widget.truncate();
		await Widget.create({ id: "p1", name: "orig", kind: "k" });
		// Select a non-PK column only — the PK must still be loaded.
		const w = await Widget.query().select("name").where("id", "p1").first();
		if (!w) throw new Error("expected row");
		expect(w.id).toBe("p1"); // PK auto-included
		w.name = "changed";
		await w.save(); // must UPDATE, not INSERT
		expect((await Widget.all()).length).toBe(1);
		expect((await Widget.find("p1"))?.name).toBe("changed");
	});

	it("updateOrCreateMany / fetchOrCreateMany / fetchOrNewUpMany keyed by a unique column", async () => {
		await Widget.truncate();
		await Widget.create({ id: "k1", name: "orig", kind: "a" });

		// updateOrCreateMany: k1 updates, k2 inserts (one transaction).
		const uoc = await Widget.updateOrCreateMany("id", [
			{ id: "k1", name: "updated", kind: "a" },
			{ id: "k2", name: "new", kind: "b" },
		]);
		expect(uoc.length).toBe(2);
		expect((await Widget.find("k1"))?.name).toBe("updated");
		expect((await Widget.find("k2"))?.name).toBe("new");

		// fetchOrCreateMany: existing rows are returned UNTOUCHED, misses created.
		await Widget.fetchOrCreateMany("id", [
			{ id: "k1", name: "SHOULD-NOT-OVERWRITE", kind: "a" },
			{ id: "k3", name: "created", kind: "c" },
		]);
		expect((await Widget.find("k1"))?.name).toBe("updated");
		expect((await Widget.find("k3"))?.name).toBe("created");

		// fetchOrNewUpMany: a miss becomes an UNPERSISTED in-memory instance.
		const fresh = await Widget.fetchOrNewUpMany("id", [
			{ id: "k4", name: "ghost", kind: "d" },
		]);
		expect(first(fresh).$isPersisted).toBe(false);
		expect(await Widget.find("k4")).toBeNull();
	});

	it("a subclass's own static table wins after its parent has booted", async () => {
		await Widget.truncate();
		await Widget.create({ id: "w1", name: "parent", kind: "a" });
		await Gadget.create({ id: "g1", name: "child", kind: "b" });
		const gadgets = await conn.query<{ id: string }>("SELECT id FROM gadgets");
		const widgets = await conn.query<{ id: string }>("SELECT id FROM widgets");
		expect(gadgets.map((r) => r.id)).toEqual(["g1"]);
		expect(widgets.map((r) => r.id)).toEqual(["w1"]);
		expect((await Gadget.all()).map((g) => g.id)).toEqual(["g1"]);
	});

	it("a subclass without a table of its own maps its own class, not its parent's table", async () => {
		await Widget.truncate();
		await Widget.create({ id: "w1", name: "parent", kind: "a" });
		await Gizmo.create({ id: "z1", name: "child", kind: "b" });
		await Part.create({ id: "p1", name: "parent" });
		await Spare.create({ id: "s1", name: "child" });
		const ids = async (table: string) =>
			(await conn.query<{ id: string }>(`SELECT id FROM ${table}`)).map(
				(r) => r.id,
			);
		expect(await ids("gizmos")).toEqual(["z1"]);
		expect(await ids("widgets")).toEqual(["w1"]);
		expect(await ids("spares")).toEqual(["s1"]);
		expect(await ids("parts")).toEqual(["p1"]);
		expect((await Gizmo.all()).map((g) => g.id)).toEqual(["z1"]);
		expect(Spare.$getColumnAlias("id")).toBe("spares_id");
	});

	it("save() throws on a deleted instance (Lucid $isDeleted guard)", async () => {
		await Widget.truncate();
		const w = await Widget.create({ id: "d1", name: "x", kind: "a" });
		await w.delete();
		expect(w.$isDeleted).toBe(true);
		await expect(w.save()).rejects.toMatchObject({ code: "E_MODEL_DELETED" });
	});

	it("$isDirty getter reflects unsaved changes (Lucid parity)", async () => {
		await Widget.truncate();
		const w = await Widget.create({ id: "dy1", name: "x", kind: "a" });
		expect(w.$isDirty).toBe(false); // clean snapshot right after persist
		w.name = "y";
		expect(w.$isDirty).toBe(true);
	});

	it("loadOnce() is a no-op when the relation is already populated", async () => {
		const w = new Widget();
		w.id = "lo1";
		// Pre-populate the relation slot; no REPO_REF is set, so if loadOnce tried
		// to actually load it would throw — proving it short-circuits.
		w.parent = { sentinel: true };
		await expect(w.loadOnce("parent")).resolves.toBe(w);
	});

	it("enableForceUpdate() re-persists current state even when nothing is dirty", async () => {
		await Widget.truncate();
		await Widget.create({ id: "fu1", name: "orig", kind: "a" });
		const w = await Widget.find("fu1");
		if (!w) throw new Error("expected row");
		// Mutate the row behind atlas's back — w stays non-dirty.
		await conn.execute("UPDATE widgets SET name = 'external' WHERE id = 'fu1'");
		await w.enableForceUpdate().save();
		// The forced UPDATE re-wrote w's in-memory 'orig' over the external change.
		expect((await Widget.find("fu1"))?.name).toBe("orig");
	});

	it("query().sideload() threads context onto every hydrated instance ($sideloaded)", async () => {
		await Widget.truncate();
		await Widget.create({ id: "s1", name: "a", kind: "z" });
		const w = first(
			await Widget.query().where("kind", "z").sideload({ tenantId: 42 }).exec(),
		);
		expect(w.$sideloaded).toEqual({ tenantId: 42 });
		// A plain query does not carry sideloaded context.
		const plain = first(await Widget.query().where("kind", "z").exec());
		expect(plain.$sideloaded).toEqual({});
	});

	it("query().pojo() returns raw rows without hydration", async () => {
		await Widget.truncate();
		await Widget.create({ id: "p1", name: "raw", kind: "z" });
		const rows = await Widget.query().where("kind", "z").pojo();
		expect(rows).toEqual([{ id: "p1", name: "raw", kind: "z" }]);
		expect(rows[0]).not.toBeInstanceOf(Widget);
	});

	it("query().pojo().first() returns a single raw row", async () => {
		await Widget.truncate();
		await Widget.create({ id: "p1", name: "raw", kind: "z" });
		await Widget.create({ id: "p2", name: "other", kind: "z" });

		// Lucid's own code calls `query.pojo().first()`; ours was terminal, so
		// there was nothing to chain onto.
		const row = await Widget.query()
			.where("kind", "z")
			.orderBy("id")
			.pojo()
			.first();

		expect(row).toEqual({ id: "p1", name: "raw", kind: "z" });
	});

	it("query().pojo().first() answers null when nothing matches", async () => {
		await Widget.truncate();
		expect(await Widget.query().where("kind", "nope").pojo().first()).toBe(
			null,
		);
	});

	it("query().pluck() returns one column's values", async () => {
		await Widget.truncate();
		await Widget.create({ id: "p1", name: "raw", kind: "z" });
		await Widget.create({ id: "p2", name: "other", kind: "z" });

		const names = await Widget.query()
			.where("kind", "z")
			.orderBy("id")
			.pluck<string>("name");

		expect(names).toEqual(["raw", "other"]);
	});

	it("useTransaction binds save() to a transaction (Lucid model.useTransaction)", async () => {
		await Widget.truncate();
		await transaction(conn, async (trx) => {
			const w = new Widget();
			w.id = "tx1";
			w.name = "n";
			w.kind = "k";
			expect(w.useTransaction(trx)).toBe(w); // chainable
			expect(w.$trx).toBe(trx);
			await w.save(); // runs inside trx
		});
		// committed → visible on the default connection
		expect((await Widget.find("tx1"))?.name).toBe("n");
	});

	// Runs last: it truncates, so it must not precede an order-dependent test.
	it("create() throws on an unknown property; allowExtraProperties drops it (Lucid)", async () => {
		await Widget.truncate();
		// A stray/typo'd key is a bug — Lucid throws by default.
		await expect(
			Widget.create({ id: "x1", name: "n", kind: "k", bogus: 1 }),
		).rejects.toThrow(/not a column on Widget/);

		// Opt out: the unknown key is silently dropped.
		const w = await Widget.create(
			{ id: "x2", name: "ok", kind: "k", bogus: 1 },
			{ allowExtraProperties: true },
		);
		expect(w.name).toBe("ok");
		expect((await Widget.find("x2"))?.name).toBe("ok");
	});
});

it("is a whole promise, not just a thenable", async () => {
	await Widget.truncate();
	await Widget.create({ id: "pp1", name: "promise", kind: "z" });

	// `await query` worked while `query.catch(fn)` and `query.finally(fn)`
	// threw "not a function" — a value that answers to `then` and nothing
	// else surprises anyone treating it as the promise it looks like.
	let ran = false;
	const rows = await Widget.query()
		.where("kind", "z")
		.finally(() => {
			ran = true;
		});

	expect(rows).toHaveLength(1);
	expect(ran).toBe(true);
});

it("routes a query failure through catch()", async () => {
	const caught = await Widget.query()
		.whereRaw("this is not sql")
		.catch(() => "handled" as const);

	expect(caught).toBe("handled");
});
