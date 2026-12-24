/**
 * platform/orbit.ts stands in for Node in an orbit app: the same answers as
 * platform/node.ts, without Node.
 */

import { readFileSync } from "node:fs";
import { describe, expect, it, vi } from "vitest";
import * as node from "../../src/platform/node.js";
import * as orbit from "../../src/platform/orbit.js";

describe("atlas > the orbit platform answers as Node", () => {
	it("exports the same names", () => {
		expect(Object.keys(orbit).sort()).toEqual(Object.keys(node).sort());
	});

	it("bytes and base64", () => {
		for (let length = 0; length < 70; length++) {
			const bytes = Uint8Array.from({ length }, (_, at) => (at * 97) % 256);
			const base64 = node.bytesToBase64(bytes);
			expect(orbit.bytesToBase64(bytes)).toBe(base64);
			expect(orbit.base64ToBytes(base64)).toEqual(bytes);
		}
		for (const loose of ["_-8", "+/8=", "A P8=\n", "A", ""]) {
			expect(orbit.base64ToBytes(loose)).toEqual(node.base64ToBytes(loose));
		}
	});

	it("text and base64", () => {
		for (const text of ["", "plain", '{"v":["é😀%25",null]}', "\u0000~"]) {
			const base64 = node.textToBase64(text);
			expect(orbit.textToBase64(text)).toBe(base64);
			expect(orbit.base64ToText(base64)).toBe(text);
		}
		expect(() => orbit.base64ToText("/w==")).toThrow();
	});

	it("random values of the asked size", () => {
		expect(orbit.randomHex(6)).toMatch(/^[0-9a-f]{12}$/);
		expect(orbit.randomUUID()).toMatch(/^[0-9a-f-]{36}$/);
	});

	it.each([
		["node", node],
		["orbit", orbit],
	])("events on %s", (_, { EventEmitter }) => {
		const events = new EventEmitter();
		const heard: string[] = [];
		const on = (what: unknown) => heard.push(`on ${what}`);
		const once = (what: unknown) => heard.push(`once ${what}`);
		events.setMaxListeners(0);
		events.on("a", on);
		events.on("a", on);
		events.once("a", once);
		expect(events.listenerCount("a")).toBe(3);
		expect(events.emit("a", 1)).toBe(true);
		events.off("a", on);
		events.off("a", once);
		expect(events.emit("a", 2)).toBe(true);
		events.off("a", on);
		expect(events.emit("a", 3)).toBe(false);
		expect(heard).toEqual(["on 1", "on 1", "once 1", "on 2"]);
	});

	it("a store that lasts as long as the work it is given to", async () => {
		const scope = new orbit.AsyncLocalStorage<true>();
		const work = scope.run(true, async () => {
			await Promise.resolve();
			return scope.getStore();
		});
		expect(await work).toBe(true);
		expect(scope.getStore()).toBeUndefined();
		const failed = scope.run(true, () => Promise.reject(new Error("no")));
		await expect(failed).rejects.toThrow("no");
		expect(scope.getStore()).toBeUndefined();
		expect(() =>
			scope.run(true, () => {
				throw new Error("now");
			}),
		).toThrow("now");
		expect(scope.getStore()).toBeUndefined();
	});

	it("warns without throwing", () => {
		const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
		const error = new Error("lost");
		orbit.warn(error);
		expect(warn).toHaveBeenCalledWith(error);
		warn.mockRestore();
	});
});

/** What an app's bundler reaches from `entry`: the `react-native` side of each `#` import. */
function reached(entry: string, from: URL, seen: Map<string, string>): void {
	const manifest = JSON.parse(
		readFileSync(new URL("../../package.json", import.meta.url), "utf8"),
	);
	const url = entry.startsWith("#")
		? new URL(
				`../../${manifest.imports[entry]["react-native"]}`,
				import.meta.url,
			)
		: new URL(entry.replace(/\.js$/, ".ts"), from);
	if (seen.has(url.href)) return;
	const source = readFileSync(url, "utf8");
	seen.set(url.href, source);
	const imports =
		/^(?:import|export)\s+(?!type\b)(?:[^"';]*?\sfrom\s+)?"([^"]+)"/gm;
	for (const [, target = ""] of source.matchAll(imports)) {
		if (/^[#.]/.test(target)) reached(target, url, seen);
	}
}

describe("atlas > an orbit app's bundle", () => {
	it.each(["orm.ts", "orbit.ts", "services/db.ts", "lucid-schema.rn.ts"])(
		"reaches no Node module from %s",
		(entry) => {
			const seen = new Map<string, string>();
			reached(`./${entry}`, new URL("../../src/", import.meta.url), seen);
			expect(seen.size).toBeGreaterThan(5);
			const node = [...seen]
				.filter(([, source]) => /from "node:|\bBuffer\.from/.test(source))
				.map(([file]) => file);
			expect(node).toEqual([]);
		},
	);
});
