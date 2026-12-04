/**
 * `@c9up/atlas/outbox`: ream's durable events on PostgreSQL.
 *
 * ```ts
 * // config/events.ts
 * import { deliveryGuards, outboxStores } from '@c9up/atlas/outbox'
 *
 * export default defineConfig({
 *   outbox: {
 *     store: outboxStores.database(),
 *     guard: deliveryGuards.database(),
 *   },
 * })
 * ```
 *
 * The helpers follow `@adonisjs/limiter`'s `stores.database({ tableName,
 * connectionName })`. They return factories: the connection is looked up when
 * the events provider builds the outbox, once atlas has opened it.
 */

import type { DatabaseConnection } from "../BaseRepository.js";
import { E_ATLAS_CONNECTION_UNAVAILABLE } from "../errors.js";
import { getConnection, getDb, primaryConnectionName } from "../services/db.js";
import { PostgresDeliveryGuard } from "./PostgresDeliveryGuard.js";
import { PostgresOutboxStore } from "./PostgresOutboxStore.js";

export type { OutboxMigrationOptions } from "./migration.js";
export { outboxMigrationSource } from "./migration.js";
export type { PostgresDeliveryGuardOptions } from "./PostgresDeliveryGuard.js";
export { PostgresDeliveryGuard } from "./PostgresDeliveryGuard.js";
export type { PostgresOutboxStoreOptions } from "./PostgresOutboxStore.js";
export { PostgresOutboxStore } from "./PostgresOutboxStore.js";
export type {
	DeliveryClaim,
	DeliveryMark,
	OutboxDeadLetter,
	OutboxEnvelope,
	OutboxRow,
} from "./ports.js";

export interface DatabaseStoreConfig {
	/** A connection of `config/database.ts`. Default: the default connection. */
	readonly connectionName?: string;
	/** Default `outbox`. */
	readonly tableName?: string;
	/** See {@link PostgresOutboxStoreOptions.tenant}. */
	readonly tenant?: () => string | null | undefined;
}

export interface DatabaseGuardConfig {
	readonly connectionName?: string;
	/** Default `event_deliveries`. */
	readonly tableName?: string;
}

function connectionFor(name: string | undefined): DatabaseConnection {
	const connection = name === undefined ? getDb() : getConnection(name);
	if (connection === undefined) {
		throw new E_ATLAS_CONNECTION_UNAVAILABLE([name ?? primaryConnectionName()]);
	}
	return connection;
}

export const outboxStores = {
	/** The outbox on a table of an atlas PostgreSQL connection. */
	database(config: DatabaseStoreConfig = {}): () => PostgresOutboxStore {
		return () =>
			new PostgresOutboxStore({
				connection: connectionFor(config.connectionName),
				...(config.tableName === undefined
					? {}
					: { tableName: config.tableName }),
				...(config.tenant === undefined ? {} : { tenant: config.tenant }),
			});
	},
};

export const deliveryGuards = {
	/** The delivery guard on a table of an atlas PostgreSQL connection. */
	database(config: DatabaseGuardConfig = {}): () => PostgresDeliveryGuard {
		return () =>
			new PostgresDeliveryGuard({
				connection: connectionFor(config.connectionName),
				...(config.tableName === undefined
					? {}
					: { tableName: config.tableName }),
			});
	},
};
