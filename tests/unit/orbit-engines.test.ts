/** The turns transactions take on the one connection an orbit app has for them. */

import { afterEach, describe, expect, it, vi } from "vitest";
import { oneAtATime } from "../../src/engines.rn.js";

afterEach(() => {
	vi.useRealTimers();
});

describe("atlas > an orbit app's transactions", () => {
	it("run one at a time, in the order asked", async () => {
		const turn = oneAtATime();
		const order: number[] = [];
		await Promise.all(
			[1, 2, 3].map(async (n) => {
				const end = await turn();
				order.push(n);
				await Promise.resolve();
				order.push(-n);
				end();
				end();
			}),
		);
		expect(order).toEqual([1, -1, 2, -2, 3, -3]);
	});

	it("give up after a while, and leave the turn to the next", async () => {
		vi.useFakeTimers();
		const turn = oneAtATime();
		const end = await turn();
		const stuck = expect(turn()).rejects.toMatchObject({
			code: "E_ATLAS_CONNECTION_FAILED",
		});
		await vi.advanceTimersByTimeAsync(30_000);
		await stuck;
		const next = turn();
		end();
		(await next)();
		(await turn())();
	});
});
