/**
 * The shapes of ream's durable-event ports (`OutboxStore`, `DeliveryGuard`),
 * declared here instead of imported: atlas stays installable next to any ream
 * version, and the classes of this module satisfy ream's interfaces
 * structurally.
 */

/** An event as the outbox keeps it: what ream's `envelopeOf` builds. */
export interface OutboxEnvelope {
	readonly type: string;
	readonly eventId: string;
	readonly data: unknown;
	/** ISO 8601. */
	readonly occurredAt: string;
	readonly correlationId?: string;
}

/** One event waiting in the outbox. */
export interface OutboxRow {
	readonly envelope: OutboxEnvelope;
	readonly attempts: number;
	readonly availableAt: Date;
	readonly lastError?: string;
}

/** A row kept after its last attempt. */
export interface OutboxDeadLetter extends OutboxRow {
	readonly buriedAt: Date;
	/** The tenant the row was written for, when the table has the column. */
	readonly tenantId?: string;
}

/** What a delivery guard answers to a claim. */
export type DeliveryClaim = "claimed" | "done" | "busy";

/**
 * What a guard answers to a done mark written in a transaction: `marked`, or
 * `done` when another delivery had already marked the key.
 */
export type DeliveryMark = "marked" | "done";

/** Whether a stored value still has the envelope shape. */
export function isOutboxEnvelope(value: unknown): value is OutboxEnvelope {
	if (typeof value !== "object" || value === null) return false;
	if (!("type" in value) || typeof value.type !== "string") return false;
	if (!("eventId" in value) || typeof value.eventId !== "string") return false;
	if (!("occurredAt" in value) || typeof value.occurredAt !== "string") {
		return false;
	}
	if (!("data" in value)) return false;
	return (
		!("correlationId" in value) ||
		value.correlationId === undefined ||
		typeof value.correlationId === "string"
	);
}
