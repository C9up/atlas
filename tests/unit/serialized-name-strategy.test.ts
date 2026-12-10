/**
 * A naming strategy's `serializedName()` is the default `serializeAs` of every
 * column and computed property, as in Lucid (`$addColumn` / `$addComputed`).
 * An explicit `serializeAs` still wins, `null` still hides. The strategy is the
 * one of the class that declared the property, read when the model serializes.
 */
import "reflect-metadata";
import { describe, expect, it } from "vitest";
import { BaseEntity } from "../../src/BaseEntity.js";
import { Column, computed, PrimaryKey } from "../../src/decorators/entity.js";
import {
	CamelCaseNamingStrategy,
	defaultNamingStrategy,
	type NamingStrategy,
} from "../../src/naming/NamingStrategy.js";

/** Serializes `fullName` as `full_name`. */
class SnakeSerialized extends CamelCaseNamingStrategy {
	override serializedName(propertyName: string): string {
		return propertyName.replace(/[A-Z]/g, (c) => `_${c.toLowerCase()}`);
	}
}

class Member extends BaseEntity {
	static namingStrategy = new SnakeSerialized();
	@PrimaryKey() declare id: number;
	@Column() declare fullName: string;
	@Column({ serializeAs: "mail" }) declare emailAddress: string;
	@Column({ serializeAs: null }) declare passwordHash: string;
	@Column({ serialize: (v: unknown) => String(v).toUpperCase() })
	declare nickName: string;

	@computed()
	get displayName(): string {
		return `${this.fullName} (${this.nickName})`;
	}
}

// Declares its columns with the default strategy; the subclass's strategy
// applies to the column the subclass declares, not to the inherited ones.
class Ticket extends BaseEntity {
	@PrimaryKey() declare id: number;
	@Column() declare createdOn: string;
}
class LegacyTicket extends Ticket {
	static namingStrategy = new SnakeSerialized();
	@Column() declare badgeCode: string;
}

// The strategy is assigned after the class body, once the decorators ran.
class LateMember extends BaseEntity {
	static namingStrategy: NamingStrategy = defaultNamingStrategy;
	@PrimaryKey() declare id: number;
	@Column() declare fullName: string;
}
LateMember.namingStrategy = new SnakeSerialized();

describe("atlas > naming strategy serializedName()", () => {
	it("names every column and computed key, an explicit serializeAs winning", () => {
		const member = new Member();
		member.id = 1;
		member.fullName = "Ann Lee";
		member.emailAddress = "ann@x.test";
		member.passwordHash = "secret";
		member.nickName = "annie";
		expect(member.toJSON()).toEqual({
			id: 1,
			full_name: "Ann Lee",
			mail: "ann@x.test",
			nick_name: "ANNIE",
			display_name: "Ann Lee (annie)",
		});
	});

	it("takes the strategy of the class that declared the column", () => {
		const ticket = new LegacyTicket();
		ticket.id = 2;
		ticket.createdOn = "2026-01-01";
		ticket.badgeCode = "B7";
		expect(ticket.toJSON()).toEqual({
			id: 2,
			createdOn: "2026-01-01",
			badge_code: "B7",
		});
	});

	it("applies a strategy assigned after the class body", () => {
		const member = new LateMember();
		member.id = 3;
		member.fullName = "Bo";
		expect(member.toJSON()).toEqual({ id: 3, full_name: "Bo" });
	});
});
