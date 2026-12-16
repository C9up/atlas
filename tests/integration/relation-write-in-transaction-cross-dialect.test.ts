/**
 * A related row created inside a transaction can take its own related writes
 * in that same transaction. `user.related('posts').create()` runs in a
 * savepoint; once the savepoint is released, the new post must point at the
 * enclosing transaction, not at the finished savepoint, which refuses any
 * statement (E_ATLAS_TRANSACTION_FINISHED). Factories with nested `.with()`
 * go through this path.
 */
import "reflect-metadata";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import {
	type AsyncDatabaseConnection,
	createNapiConnection,
} from "../../src/adapters/NapiDbAdapter.js";
import {
	BaseEntity,
	BaseRepository,
	Column,
	Entity,
	HasMany,
	PrimaryKey,
} from "../../src/index.js";
import { setAtlasDialect } from "../../src/query/native.js";

@Entity("rt_users")
class RtUser extends BaseEntity {
	@PrimaryKey() declare id: string;
	@HasMany(() => RtPost, { foreignKey: "user_id" })
	declare posts: RtPost[];
}

@Entity("rt_posts")
class RtPost extends BaseEntity {
	@PrimaryKey() declare id: string;
	@Column() declare userId: string;
	@HasMany(() => RtComment, { foreignKey: "post_id" })
	declare comments: RtComment[];
}

@Entity("rt_comments")
class RtComment extends BaseEntity {
	@PrimaryKey() declare id: string;
	@Column() declare postId: string;
}

function suite(
	label: string,
	url: string,
	dialect: "sqlite" | "postgres" | "mysql",
) {
	(url ? describe : describe.skip)(
		`relation writes in a transaction ${label}`,
		() => {
			let c: AsyncDatabaseConnection;

			const count = async (table: string): Promise<number> => {
				const rows = await c.query<{ n: number }>(
					`SELECT COUNT(*) AS n FROM ${table}`,
					[],
				);
				return Number(rows[0]?.n);
			};

			beforeAll(async () => {
				setAtlasDialect(dialect);
				c = await createNapiConnection(url, 1, 2);
				for (const t of ["rt_comments", "rt_posts", "rt_users"]) {
					await c.execute(`DROP TABLE IF EXISTS ${t}`);
				}
				await c.execute("CREATE TABLE rt_users (id VARCHAR(20) PRIMARY KEY)");
				await c.execute(
					"CREATE TABLE rt_posts (id VARCHAR(20) PRIMARY KEY, user_id VARCHAR(20))",
				);
				await c.execute(
					"CREATE TABLE rt_comments (id VARCHAR(20) PRIMARY KEY, post_id VARCHAR(20))",
				);
			});
			afterAll(async () => {
				for (const t of ["rt_comments", "rt_posts", "rt_users"]) {
					await c?.execute(`DROP TABLE IF EXISTS ${t}`);
				}
				await c?.close();
			});
			beforeEach(async () => {
				for (const t of ["rt_comments", "rt_posts", "rt_users"]) {
					await c.execute(`DELETE FROM ${t}`, []);
				}
			});

			it("writes a grandchild through a child created in the same transaction", async () => {
				if (!c.transaction) throw new Error("connection lacks transaction()");
				await c.transaction(async (trx) => {
					const users = new BaseRepository(RtUser, c).useTransaction(trx);
					const user = await users.create({ id: "u1" });
					const post = await user.related("posts").create({ id: "p1" });
					await post.related("comments").create({ id: "c1" });
				});
				expect(await count("rt_comments")).toBe(1);
			});

			it("keeps the grandchild inside the transaction: an outer rollback undoes it", async () => {
				if (!c.transaction) throw new Error("connection lacks transaction()");
				await expect(
					c.transaction(async (trx) => {
						const users = new BaseRepository(RtUser, c).useTransaction(trx);
						const user = await users.create({ id: "u1" });
						const post = await user.related("posts").create({ id: "p1" });
						await post.related("comments").create({ id: "c1" });
						throw new Error("outer");
					}),
				).rejects.toThrow("outer");
				expect(await count("rt_users")).toBe(0);
				expect(await count("rt_posts")).toBe(0);
				expect(await count("rt_comments")).toBe(0);
			});

			it("points the rows at the pool once the transaction commits", async () => {
				if (!c.transaction) throw new Error("connection lacks transaction()");
				const post = await c.transaction(async (trx) => {
					const users = new BaseRepository(RtUser, c).useTransaction(trx);
					const user = await users.create({ id: "u1" });
					return user.related("posts").create({ id: "p1" });
				});
				await post.related("comments").create({ id: "c1" });
				expect(await count("rt_comments")).toBe(1);
			});
		},
	);
}

suite("sqlite", "sqlite::memory:", "sqlite");
suite("postgres", process.env.ATLAS_TEST_PG_URL ?? "", "postgres");
suite("mysql", process.env.ATLAS_TEST_MYSQL_URL ?? "", "mysql");
