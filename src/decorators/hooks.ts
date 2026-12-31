/**
 * Lifecycle hook decorators — Lucid-compatible hook surface.
 *
 * Decorate a static method on an entity with one of the hooks below; Atlas
 * fires it at the matching point in the BaseRepository CRUD pipeline. Hooks
 * are inherited from the prototype chain — a hook on a parent entity also
 * fires for subclasses.
 *
 *     class User extends BaseEntity {
 *       @beforeSave()
 *       static async hashPassword(user: User) {
 *         if (user.isDirty('password')) {
 *           user.password = await hash(user.password)
 *         }
 *       }
 *     }
 *
 * @implements Story 32.1
 */

import "reflect-metadata";
import type { BaseEntity } from "../BaseEntity.js";
import { E_ATLAS_INTERNAL, E_ATLAS_INVALID_HOOK } from "../errors.js";
import type { ModelQuery, Paginator } from "../ModelQuery.js";

/** All hook kinds Atlas supports — mirrors Lucid's surface. */
export type HookKind =
	| "beforeSave"
	| "afterSave"
	| "beforeCreate"
	| "afterCreate"
	| "beforeUpdate"
	| "afterUpdate"
	| "beforeDelete"
	| "afterDelete"
	| "beforeFind"
	| "afterFind"
	| "beforeFetch"
	| "afterFetch"
	| "beforePaginate"
	| "afterPaginate";

/** Argument shape for each hook kind. */
export interface HookArgs {
	beforeSave: BaseEntity;
	afterSave: BaseEntity;
	beforeCreate: BaseEntity;
	afterCreate: BaseEntity;
	beforeUpdate: BaseEntity;
	afterUpdate: BaseEntity;
	beforeDelete: BaseEntity;
	afterDelete: BaseEntity;
	beforeFind: ModelQuery<BaseEntity>;
	afterFind: BaseEntity | null;
	beforeFetch: ModelQuery<BaseEntity>;
	afterFetch: BaseEntity[];
	// Adonis Lucid: beforePaginate receives the [countQuery, query] tuple (mutate
	// both to keep count and results in sync); afterPaginate receives the paginator.
	beforePaginate: [ModelQuery<BaseEntity>, ModelQuery<BaseEntity>];
	afterPaginate: Paginator<BaseEntity>;
}

/**
 * The event half of a hook kind — what `Model.before(event)` takes. Lucid
 * spells these lower-case (`'save'`, `'create'`) and prefixes them itself.
 */
export type HookEvent =
	"save" | "create" | "update" | "delete" | "find" | "fetch" | "paginate";

/** `'save'` → `'Save'`, so `before` + event names the registry key. */
export function capitalize<E extends string>(event: E): Capitalize<E> {
	const capitalized = event.charAt(0).toUpperCase() + event.slice(1);
	if (!isCapitalizedOf(capitalized, event)) {
		throw new E_ATLAS_INTERNAL([`cannot capitalize ${JSON.stringify(event)}`]);
	}
	return capitalized;
}

function isCapitalizedOf<E extends string>(
	value: string,
	event: E,
): value is Capitalize<E> {
	return value === event.charAt(0).toUpperCase() + event.slice(1);
}

/** A hook handler is a static function that receives the kind-specific arg. */
export type HookHandler<K extends HookKind = HookKind> = (
	arg: HookArgs[K],
) => void | Promise<void>;

const HOOKS_KEY = Symbol.for("atlas:hooks");

/** Per-entity-class store: kind → handlers. Walked at fire time across the prototype chain. */
/**
 * Handlers per kind. Stored untyped: a handler for one kind takes that kind's
 * argument only, so no single handler type fits every list; each read checks
 * the entries back into the kind's own handler type.
 */
type HookRegistry = Partial<Record<HookKind, unknown[]>>;

function getOwnRegistry(target: object): HookRegistry {
	const existing: unknown = Reflect.getOwnMetadata(HOOKS_KEY, target);
	if (isHookRegistry(existing)) return existing;
	const registry: HookRegistry = {};
	Reflect.defineMetadata(HOOKS_KEY, registry, target);
	registriesCreated++;
	return registry;
}

/** Moves when a class gets its registry, which adds one to its subclasses' chains. */
let registriesCreated = 0;

const chains = new WeakMap<
	object,
	{ created: number; registries: HookRegistry[] }
>();

/**
 * The registries of a class and its parents, the most-base class first.
 *
 * The registries are kept, not the handlers in them: one added or removed later
 * is seen by the next read.
 */
function registriesOf(entityClass: object): readonly HookRegistry[] {
	const kept = chains.get(entityClass);
	if (kept !== undefined && kept.created === registriesCreated) {
		return kept.registries;
	}
	const registries: HookRegistry[] = [];
	let ctor: object | null = entityClass;
	while (ctor && ctor !== Function.prototype && Reflect.get(ctor, "name")) {
		const registry: unknown = Reflect.getOwnMetadata(HOOKS_KEY, ctor);
		if (isHookRegistry(registry)) registries.unshift(registry);
		ctor = Object.getPrototypeOf(ctor);
	}
	chains.set(entityClass, { created: registriesCreated, registries });
	return registries;
}

function isHookRegistry(value: unknown): value is HookRegistry {
	if (typeof value !== "object" || value === null) return false;
	for (const v of Object.values(value)) {
		if (v !== undefined && !Array.isArray(v)) return false;
	}
	return true;
}

function isHookHandler(value: unknown): value is HookHandler {
	return typeof value === "function";
}

/** A registered handler, read back as the handler type of the kind it was registered under. */
function isHandlerOf<K extends HookKind>(
	value: unknown,
	_kind: K,
): value is HookHandler<K> {
	return typeof value === "function";
}

/** Register a static method on the class as a hook handler. */
function register(kind: HookKind): MethodDecorator {
	return (target, propertyKey) => {
		// target is the constructor for static methods, the prototype for instance methods
		const ctor = typeof target === "function" ? target : target.constructor;
		const handler: unknown = Reflect.get(ctor, propertyKey);
		if (!isHookHandler(handler)) {
			throw new E_ATLAS_INVALID_HOOK([
				`@${kind} must decorate a static method, got ${String(propertyKey)}`,
			]);
		}
		const registry = getOwnRegistry(ctor);
		if (!registry[kind]) registry[kind] = [];
		registry[kind]?.push(handler);
	};
}

// ─── Decorators (one per hook kind) ───────────────────────────

export const beforeSave = (): MethodDecorator => register("beforeSave");
export const afterSave = (): MethodDecorator => register("afterSave");
export const beforeCreate = (): MethodDecorator => register("beforeCreate");
export const afterCreate = (): MethodDecorator => register("afterCreate");
export const beforeUpdate = (): MethodDecorator => register("beforeUpdate");
export const afterUpdate = (): MethodDecorator => register("afterUpdate");
export const beforeDelete = (): MethodDecorator => register("beforeDelete");
export const afterDelete = (): MethodDecorator => register("afterDelete");
export const beforeFind = (): MethodDecorator => register("beforeFind");
export const afterFind = (): MethodDecorator => register("afterFind");
export const beforeFetch = (): MethodDecorator => register("beforeFetch");
export const afterFetch = (): MethodDecorator => register("afterFetch");
export const beforePaginate = (): MethodDecorator => register("beforePaginate");
export const afterPaginate = (): MethodDecorator => register("afterPaginate");

/**
 * Walk the prototype chain and collect every handler registered for `kind`.
 * Parent-class hooks fire BEFORE child-class hooks (so a base entity can set
 * up scoping that the child then refines).
 */
export function collectHooks<K extends HookKind>(
	entityClass: new (...args: unknown[]) => BaseEntity,
	kind: K,
): HookHandler<K>[] {
	const handlers: HookHandler<K>[] = [];
	for (const registry of registriesOf(entityClass)) {
		const registered = registry[kind];
		if (registered === undefined) continue;
		for (const handler of registered) {
			if (isHandlerOf(handler, kind)) handlers.push(handler);
		}
	}
	return handlers;
}

/**
 * Fire every handler for `kind` sequentially. Awaits each one so a hook can
 * mutate the entity before the next hook (or the persistence step) sees it.
 * If any hook throws, the whole operation aborts and the error propagates.
 */
export async function fireHooks<K extends HookKind>(
	entityClass: new (...args: unknown[]) => BaseEntity,
	kind: K,
	arg: HookArgs[K],
): Promise<void> {
	const handlers = collectHooks(entityClass, kind);
	for (const handler of handlers) {
		await handler(arg);
	}
}

/**
 * Register a hook at RUNTIME, without a decorator — Lucid's
 * `Model.before(event, handler)` / `Model.after(event, handler)`, which do
 * `this.$hooks.add(\`before:${event}\`, handler)`.
 *
 * The decorators cover the common case (a static method on the entity), but a
 * hook that comes from somewhere else — a plugin, a test, a package wiring
 * itself into an app's models — has no class body to decorate. Lucid supports
 * both; so does this.
 *
 * Handlers land in the SAME per-class registry the decorators write to, so the
 * ordering rule is unchanged: parent classes fire before child classes, and
 * within a class, registration order.
 */
export function addHook<K extends HookKind>(
	entityClass: object,
	kind: K,
	handler: HookHandler<K>,
): void {
	if (!isHookHandler(handler)) {
		throw new E_ATLAS_INVALID_HOOK([`${kind} hook must be a function`]);
	}
	const registry = getOwnRegistry(entityClass);
	const list: unknown[] = registry[kind] ?? [];
	list.push(handler);
	registry[kind] = list;
}

/**
 * Drop a handler registered with {@link addHook} (or a decorator, if you hold
 * the same reference). Returns whether one was removed — a test that adds a
 * hook needs a way to take it back out.
 */
export function removeHook<K extends HookKind>(
	entityClass: object,
	kind: K,
	handler: HookHandler<K>,
): boolean {
	const registry: unknown = Reflect.getOwnMetadata(HOOKS_KEY, entityClass);
	if (!isHookRegistry(registry)) return false;
	const list = registry[kind];
	if (!list) return false;
	const index = list.indexOf(handler);
	if (index === -1) return false;
	list.splice(index, 1);
	return true;
}
