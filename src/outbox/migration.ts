/**
 * The migration that creates the outbox tables, written into the app by
 * `make:outbox-migration` (the way `@adonisjs/limiter` writes
 * `create_rate_limits_table`): a plain migration file the app owns and can
 * edit.
 */

import { quotedTable } from "./sql.js";

export interface OutboxMigrationOptions {
	/** Add a nullable `tenant_id` column (and its index) to the outbox table. */
	readonly tenant?: boolean;
	/** Default `outbox`. */
	readonly outboxTable?: string;
	/** Default `event_deliveries`. */
	readonly deliveriesTable?: string;
}

/** The source of the migration file. */
export function outboxMigrationSource(
	options: OutboxMigrationOptions = {},
): string {
	const outbox = options.outboxTable ?? "outbox";
	const deliveries = options.deliveriesTable ?? "event_deliveries";
	// Validated here so a bad name never lands in a file.
	quotedTable(outbox, "make:outbox-migration");
	quotedTable(deliveries, "make:outbox-migration");
	const tenant = options.tenant === true;
	return `import { Migration } from '@c9up/atlas'

/**
 * The tables of the durable-event outbox (PostgreSQL).
 *
 * - \`${outbox}\`: one row per recorded event, written by the transaction of the
 *   change it describes, until every subscriber has been served.
 * - \`${deliveries}\`: which subscriber was served for which event, so a retry
 *   never serves it twice.
 */
export default class extends Migration {
  async up() {
    this.schema.createTable('${outbox}', (table) => {
      table.string('event_id', 200).primary()
      table.string('type', 200).notNullable()
      table.jsonb('envelope').notNullable()
      table.integer('attempts').notNullable().defaultTo(0)
      table.timestamptz('available_at').notNullable()
      table.text('last_error').nullable()
      table.timestamptz('buried_at').nullable()
      table.timestamptz('created_at').notNullable().defaultTo(this.now())
${
	tenant
		? `      table.string('tenant_id', 255).nullable()
      table.index('tenant_id')
`
		: ""
}      table.index(['buried_at', 'available_at'])
    })

    this.schema.createTable('${deliveries}', (table) => {
      table.string('subscriber', 200).notNullable()
      table.string('event_id', 200).notNullable()
      table.timestamptz('leased_until').nullable()
      table.timestamptz('done_at').nullable()
      table.primary(['subscriber', 'event_id'])
      table.index('done_at')
    })
  }

  async down() {
    this.schema.dropTable('${deliveries}')
    this.schema.dropTable('${outbox}')
  }
}
`;
}
