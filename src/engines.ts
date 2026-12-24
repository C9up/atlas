/**
 * Where atlas's two Rust engines come from on Node: the binaries of a checkout
 * or of the platform package. An `@c9up/orbit` app takes engines.rn.ts in its
 * place: `#engines` in package.json.
 */

import { createRequire } from "node:module";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import {
	E_ATLAS_DB_DRIVER_NOT_FOUND,
	E_ATLAS_NAPI_NOT_FOUND,
} from "./errors.js";
import type {
	checkArithmeticTail,
	compileStatement,
	ReamDatabase as NapiReamDatabase,
	namedToPositional,
} from "./native/generated.js";
import { ATLAS_PACKAGE_NAME, nativeRemedy } from "./utils/nativePackage.js";
import {
	hasFunctions,
	loadNativeBinary,
	missingFunctions,
	nativeBinarySuffix,
} from "./vendor/nativeBinary.js";

/**
 * What this module calls on the `index.<platform>.node` binary.
 *
 * The signature comes from `./native/generated.js`, derived from the `#[napi]`
 * items themselves, so it cannot drift from the Rust the way a restatement
 * here silently would. Run `pnpm build:napi-types` after touching one. The
 * guard checks the same name at load: a stale binary loads just as well.
 */
export interface NativeBinding {
	checkArithmeticTail: typeof checkArithmeticTail;
	compileStatement: typeof compileStatement;
	namedToPositional: typeof namedToPositional;
}

const NATIVE_CALLS = [
	"checkArithmeticTail",
	"compileStatement",
	"namedToPositional",
] as const;

function isNativeBinding(value: unknown): value is NativeBinding {
	return hasFunctions(value, NATIVE_CALLS);
}

const attempt = loadNativeBinary(isNativeBinding, NATIVE_CALLS, {
	packageName: ATLAS_PACKAGE_NAME,
});

/** The query compiler; refuses when it did not load, the load error as cause. */
export function loadCompiler(): NativeBinding {
	if (attempt.loaded) return attempt.binary;
	const fix = nativeRemedy("index", attempt.suffix, attempt.platformPackage);
	throw new E_ATLAS_NAPI_NOT_FOUND([fix], { cause: attempt.cause });
}

/**
 * What the `db.<platform>.node` binary exports.
 *
 * `ReamDatabase` and `ReamTransaction` come from `./native/generated.js`,
 * derived from the `#[napi]` items themselves, so neither can drift from the
 * Rust the way the restatement that used to sit here silently did. Run
 * `pnpm build:napi-types` after touching one of those signatures.
 *
 * Only `connect` is named: the class is a `#[napi(factory)]`, so there is no
 * usable constructor to reach for even though the binary exports the class.
 */
export interface NapiModule {
	ReamDatabase: { connect: typeof NapiReamDatabase.connect };
}

/**
 * What a loaded `db.<platform>.node` lacks of {@link NapiModule}, by name.
 *
 * A stale build, or one from another version, loads just as well as the right
 * one and would otherwise fail on the first connect with "connect is not a
 * function", far from the load.
 */
function missingDbExports(value: unknown): string[] {
	if (
		typeof value !== "object" ||
		value === null ||
		!("ReamDatabase" in value)
	) {
		return ["ReamDatabase"];
	}
	return missingFunctions(value.ReamDatabase, ["connect"]).map(
		(name) => `ReamDatabase.${name}`,
	);
}

function isNapiModule(value: unknown): value is NapiModule {
	return missingDbExports(value).length === 0;
}

/** Whether `cause` is Node's "no such module" (and not a module that failed to load). */
function isModuleNotFound(cause: unknown): boolean {
	return (
		cause instanceof Error && Reflect.get(cause, "code") === "MODULE_NOT_FOUND"
	);
}

/** The refusal for a driver that did not load; the load error is its `cause`. */
function driverUnavailable(
	suffix: string | undefined,
	platformPackage: string | undefined,
	cause?: unknown,
): InstanceType<typeof E_ATLAS_DB_DRIVER_NOT_FOUND> {
	return new E_ATLAS_DB_DRIVER_NOT_FOUND(
		[
			`Rust database driver not available. Fix: ${nativeRemedy("db", suffix, platformPackage)}`,
		],
		{ cause },
	);
}

/**
 * Load the database driver, `db.<suffix>.node`: from the package root, where
 * a checkout builds it (`pnpm build:napi`), or, when that file is absent, from
 * the platform package `@c9up/atlas-<suffix>`, which carries it beside the
 * query compiler.
 *
 * The query compiler goes through the vendored loader, which only knows
 * `index.<suffix>.node`; this is the same order for the other binary. A local
 * file that exists but fails to load is reported, never replaced by the
 * installed one: that is a broken build to fix. The platform package has no
 * `exports`, so its `db.<suffix>.node` resolves as a subpath.
 */
export function loadNativeDb(): NapiModule {
	const suffix = nativeBinarySuffix();
	if (suffix === undefined) throw driverUnavailable(suffix, undefined);
	const local = `db.${suffix}.node`;
	const nodeRequire = createRequire(import.meta.url);
	let loaded: unknown;
	let platformPackage: string | undefined;
	try {
		// The package root is one level up, from src and from dist alike.
		loaded = nodeRequire(
			join(dirname(fileURLToPath(import.meta.url)), "..", local),
		);
	} catch (cause) {
		if (!isModuleNotFound(cause)) {
			throw driverUnavailable(suffix, undefined, cause);
		}
		platformPackage = `${ATLAS_PACKAGE_NAME}-${suffix}`;
		try {
			loaded = nodeRequire(`${platformPackage}/${local}`);
		} catch (packageCause) {
			throw driverUnavailable(suffix, platformPackage, packageCause);
		}
	}
	if (isNapiModule(loaded)) return loaded;
	const fix =
		platformPackage === undefined
			? "rebuild it: cd packages/atlas && pnpm build:napi"
			: `install the version of ${platformPackage} that ${ATLAS_PACKAGE_NAME} pins`;
	throw new E_ATLAS_DB_DRIVER_NOT_FOUND([
		`Rust database driver ${platformPackage ?? "at the package root"} (${local}) loaded, but it lacks ${missingDbExports(loaded).join(", ")}: ` +
			`it is stale or from another version. Fix: ${fix}.`,
	]);
}
