/**
 * A SELECT served from the kept shapes must be, text and parameters, what the
 * Rust compiler answers for the same spec — and a spec the compiler refuses
 * must be refused the same way.
 */
import { describe, expect, it } from "vitest";
import {
	type AtlasDialect,
	clearCastRegistry,
	compileStatementNative,
	registerColumnCast,
	registerTableCasts,
} from "../../src/query/native.js";
import { RawSql } from "../../src/query/RawSql.js";
import { compileSelect } from "../../src/query/selectCache.js";

const DIALECTS: AtlasDialect[] = ["sqlite", "postgres", "mysql"];

/** mulberry32: the same specs on every run. */
function seeded(seed: number): () => number {
	let a = seed;
	return () => {
		a = (a + 0x6d2b79f5) | 0;
		let t = Math.imul(a ^ (a >>> 15), 1 | a);
		t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
		return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
	};
}

function outcome(run: () => unknown): unknown {
	try {
		return { ok: run() };
	} catch (error) {
		return {
			name: error instanceof Error ? error.constructor.name : typeof error,
			// The offset moves with the random mark a held value crosses under.
			message: (error instanceof Error ? error.message : String(error)).replace(
				/ at line \d+ column \d+/,
				"",
			),
		};
	}
}

function expectSame(spec: object, dialect: AtlasDialect): void {
	const reference = outcome(() => compileStatementNative(spec, dialect));
	// Twice: the first may compile and keep, the second reads what was kept.
	expect(outcome(() => compileSelect(spec, dialect))).toEqual(reference);
	expect(outcome(() => compileSelect(spec, dialect))).toEqual(reference);
}

function specMaker(random: () => number): () => object {
	const pick = <T>(from: readonly [T, ...T[]]): T =>
		from[Math.floor(random() * from.length)] ?? from[0];
	const column = () =>
		pick(["id", "users.id", "created_at", "2:id", "name", 'a"b', "", "a\0b"]);
	const value = (): unknown =>
		pick<unknown>([
			1,
			0,
			-0,
			-12,
			1.1,
			0.1 + 0.2,
			2 ** 60,
			1e21,
			Number.NaN,
			"x",
			"",
			"1",
			"é😀",
			"\ud800",
			"a?b $1 :c",
			true,
			false,
			null,
			undefined,
			12n,
			2n ** 70n,
			new Uint8Array([1, 2]),
			Buffer.from("ab"),
			new Date(0),
			{ a: 1 },
			{ column: "id", value: 1 },
			[1, 2],
			new RawSql("now()"),
			new RawSql("coalesce(?, 1)", [2]),
		]);
	const plain = (): unknown => pick<unknown>([1, 2, "x", "y", true, null, 7n]);
	const anyValue = () => (random() < 0.8 ? plain() : value());
	const list = () =>
		Array.from({ length: Math.floor(random() * 4) }, () => anyValue());
	const where = (depth: number): object => {
		const type = pick(["and", "or"]);
		const roll = random();
		if (roll < 0.12 && depth < 2)
			return {
				type,
				kind: "group",
				conditions: wheres(depth + 1),
				...(random() < 0.5 ? { negated: pick([true, false]) } : {}),
			};
		if (roll < 0.16)
			return { type, kind: "raw", sql: "a = ?", bindings: [anyValue()] };
		if (roll < 0.3)
			return {
				type,
				column: column(),
				operator: pick(["IN", "NOT IN"]),
				value: random() < 0.9 ? list() : anyValue(),
			};
		if (roll < 0.36)
			return {
				type,
				column: column(),
				operator: pick(["BETWEEN", "NOT BETWEEN"]),
				value: [anyValue(), anyValue()],
			};
		if (roll < 0.46)
			return {
				type,
				column: column(),
				operator: pick(["IS NULL", "IS NOT NULL"]),
				value: random() < 0.8 ? null : value(),
			};
		return {
			type,
			column: column(),
			operator: pick([
				"=",
				"=",
				"!=",
				"<>",
				">",
				">=",
				"<",
				"<=",
				"LIKE",
				"like",
				"NOT LIKE",
				"ILIKE",
				"NOT ILIKE",
				"; DROP",
			]),
			value: anyValue(),
		};
	};
	const wheres = (depth: number): object[] =>
		Array.from({ length: Math.floor(random() * 4) }, () => where(depth));
	const paging = () =>
		random() < 0.6 ? null : pick<unknown>([0, 1, 20, -1, 1.5, Number.NaN]);
	return () => ({
		kind: "select",
		table: pick(["users", "users", "posts", "app.users", 'x"y']),
		select: pick<string[]>([["*"], ["id"], ["id", "name"], ["count(*) as n"]]),
		selectSubqueries: [],
		selectRaw: random() < 0.05 ? [{ sql: "? as x", params: [1] }] : [],
		wheres: wheres(0),
		orderBy:
			random() < 0.6
				? []
				: [
						{
							kind: "column",
							column: column(),
							direction: pick(["asc", "desc", "sideways"]),
						},
						...(random() < 0.1
							? [{ kind: "raw", sql: "rank(?)", bindings: [1] }]
							: []),
					],
		groupBy: random() < 0.05 ? [{ kind: "column", name: "name" }] : [],
		having: [],
		limit: paging(),
		offset: paging(),
		distinct: random() < 0.2,
		distinctOn: random() < 0.05 ? ["id"] : [],
		ctes: [],
		unions:
			random() < 0.05
				? [{ sql: "SELECT 1", params: [], all: false, op: null }]
				: [],
		joins:
			random() < 0.05
				? [{ sql: "JOIN p ON p.id = ?", params: [anyValue()] }]
				: [],
		lockMode:
			random() < 0.8
				? null
				: pick(["FOR UPDATE", "FOR UPDATE SKIP LOCKED", "FOR KEY SHARE", "NO"]),
	});
}

describe("compileSelect > same answer as the compiler", () => {
	for (const dialect of DIALECTS) {
		it(`on seeded specs (${dialect})`, () => {
			clearCastRegistry();
			registerTableCasts("users", { id: "uuid", created_at: "timestamp" });
			const next = specMaker(seeded(20261226));
			for (let i = 0; i < 4000; i++) expectSame(next(), dialect);
			clearCastRegistry();
		});
	}

	it("does not confuse two lists of names that join to the same text", () => {
		const spec = (select: string[]) => ({
			kind: "select",
			table: "t",
			select,
			wheres: [],
		});
		expectSame(spec(["a", "b"]), "sqlite");
		expectSame(spec(["a1:b"]), "sqlite");
		expectSame(spec(["ab"]), "sqlite");
	});

	it("tells a negated group from a plain one", () => {
		const spec = (group: object) => ({
			kind: "select",
			table: "t",
			select: ["*"],
			wheres: [
				{
					type: "and",
					kind: "group",
					conditions: [{ type: "and", column: "id", operator: "=", value: 1 }],
					...group,
				},
			],
		});
		expectSame(spec({ negated: true }), "sqlite");
		expectSame(spec({}), "sqlite");
		expectSame(spec({ negated: false }), "sqlite");
		expect(compileSelect(spec({ negated: true }), "sqlite").statements).toEqual(
			[expect.stringContaining("NOT (")],
		);
	});

	it("never serves a kept text to an entry with a field it does not know", () => {
		const spec = (extra: object, order: object) => ({
			kind: "select",
			table: "t",
			select: ["*"],
			wheres: [
				{ type: "and", column: "id", operator: "=", value: 1, ...extra },
			],
			orderBy: [{ kind: "column", column: "id", direction: "asc", ...order }],
		});
		expectSame(spec({}, {}), "postgres");
		// A tagged entry the compiler reads another way, on the same column.
		expectSame(
			spec({ kind: "json", jsonOp: "equals", negated: false }, {}),
			"postgres",
		);
		// Refused by the compiler, so it must be refused here too.
		expectSame(spec({}, { kind: "raw", sql: "rank()" }), "postgres");
		expectSame(spec({}, { kind: "later" }), "postgres");
	});

	it("recompiles once a cast is declared, changed or cleared", () => {
		clearCastRegistry();
		const spec = {
			kind: "select",
			table: "users",
			select: ["*"],
			wheres: [{ type: "and", column: "id", operator: "=", value: "x" }],
		};
		const sql = () => compileSelect(spec, "postgres").statements[0];
		expect(sql()).not.toContain("::");
		registerColumnCast("users", "id", "uuid");
		expect(sql()).toContain("$1::uuid");
		registerTableCasts("users", { id: "date" });
		expect(sql()).toContain("$1::date");
		clearCastRegistry();
		expect(sql()).not.toContain("::");
	});

	it("hands out parameters of its own each time", () => {
		const spec = {
			kind: "select",
			table: "users",
			select: ["*"],
			wheres: [{ type: "and", column: "id", operator: "=", value: 1 }],
		};
		compileSelect(spec, "sqlite").params.push("left behind");
		compileSelect(spec, "sqlite").statements.push("left behind");
		expect(compileSelect(spec, "sqlite")).toEqual(
			compileStatementNative(spec, "sqlite"),
		);
	});
});
