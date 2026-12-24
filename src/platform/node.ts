/**
 * What atlas asks of the runtime, on Node. An `@c9up/orbit` app takes orbit.ts
 * in its place: `#platform` in package.json.
 */

import { randomBytes } from "node:crypto";

export { AsyncLocalStorage } from "node:async_hooks";
export { randomUUID } from "node:crypto";
export { EventEmitter } from "node:events";

/** The process's environment variables, read live. */
export function environment(): Readonly<Record<string, string | undefined>> {
	return process.env;
}

/** `bytes` random bytes, in hexadecimal. */
export function randomHex(bytes: number): string {
	return randomBytes(bytes).toString("hex");
}

export function bytesToBase64(bytes: Uint8Array): string {
	return Buffer.from(bytes).toString("base64");
}

export function base64ToBytes(base64: string): Uint8Array {
	return Uint8Array.from(Buffer.from(base64, "base64"));
}

/** A text's UTF-8 bytes in base64. */
export function textToBase64(text: string): string {
	return Buffer.from(text).toString("base64");
}

export function base64ToText(base64: string): string {
	return Buffer.from(base64, "base64").toString("utf-8");
}

/** Report an error nothing else handles, without throwing it. */
export function warn(error: Error): void {
	process.emitWarning(error);
}
