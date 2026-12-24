/** Bytes and BigInts given to a model or a query reach the database as such. */

import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
	BaseModel,
	Column,
	createNapiConnection,
	PrimaryKey,
} from "../../src/index.js";
import { setDb } from "../../src/services/db.js";

class Blob extends BaseModel {
	@PrimaryKey() declare id: number;
	@Column() declare data: Uint8Array | null;
	@Column() declare size: bigint | string | number;
	@Column({ type: "json" }) declare doc: object | null;
}

const BIG = 9_223_372_036_854_775_807n;

describe("atlas > integration > values JSON has no form for", () => {
	let db: Awaited<ReturnType<typeof createNapiConnection>>;

	beforeAll(async () => {
		db = await createNapiConnection("sqlite::memory:", 1, 1);
		setDb(db);
		await db.execute(
			"CREATE TABLE blobs (id INTEGER PRIMARY KEY, data BLOB, size BIGINT, doc TEXT)",
		);
	});
	afterAll(() => db.close());

	it("keeps bytes and big integers, written, updated and searched", async () => {
		const bytes = Uint8Array.from({ length: 256 }, (_, i) => i);
		await Blob.create({ data: bytes, size: BIG });
		await Blob.create({ data: Buffer.from([1, 2]), size: 2n });
		expect(
			await db.query("SELECT DISTINCT typeof(data) AS t FROM blobs"),
		).toEqual([{ t: "blob" }]);
		const [found] = await Blob.query().where("data", bytes).exec();
		expect(Array.from(found?.data ?? [])).toEqual(Array.from(bytes));
		expect(found?.size).toBe(BIG.toString());
		expect((await Blob.query().whereIn("size", [2n, 3n]).exec()).length).toBe(
			1,
		);

		const second = await Blob.findOrFail(2);
		second.data = Uint8Array.of(9);
		await second.save();
		expect(Array.from((await Blob.findOrFail(2)).data ?? [])).toEqual([9]);
	});

	it("leaves an object that looks like a mark as it is", async () => {
		const doc = { "$held:0": 0, $bytes: "AQ==" };
		const { id } = await Blob.create({ data: Uint8Array.of(1), size: 1, doc });
		expect((await Blob.findOrFail(id)).doc).toEqual(doc);
	});
});
