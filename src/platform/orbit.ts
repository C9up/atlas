/**
 * What atlas asks of the runtime, in an `@c9up/orbit` app: Hermes and the web
 * APIs orbit installs, no Node. node.ts's counterpart, same exports.
 */

type Listener = (...args: unknown[]) => void;

/** The part of Node's `EventEmitter` atlas uses. */
export class EventEmitter {
	readonly #listeners = new Map<
		string,
		Array<{ listener: Listener; once: boolean }>
	>();

	#add(event: string, listener: Listener, once: boolean): this {
		const known = this.#listeners.get(event) ?? [];
		this.#listeners.set(event, [...known, { listener, once }]);
		return this;
	}

	on(event: string, listener: Listener): this {
		return this.#add(event, listener, false);
	}

	once(event: string, listener: Listener): this {
		return this.#add(event, listener, true);
	}

	/** Removes the latest registration of `listener`, as Node's. */
	off(event: string, listener: Listener): this {
		const known = this.#listeners.get(event) ?? [];
		const at = known.map((entry) => entry.listener).lastIndexOf(listener);
		if (at >= 0) {
			this.#listeners.set(
				event,
				known.filter((_, index) => index !== at),
			);
		}
		return this;
	}

	emit(event: string, ...args: unknown[]): boolean {
		const known = this.#listeners.get(event) ?? [];
		for (const { listener, once } of known) {
			if (once) this.off(event, listener);
			Reflect.apply(listener, this, args);
		}
		return known.length > 0;
	}

	listenerCount(event: string): number {
		return this.#listeners.get(event)?.length ?? 0;
	}

	/** Nothing here warns about their number. */
	setMaxListeners(_count: number): this {
		return this;
	}
}

/**
 * One store for the whole app while `run`'s promise is pending: nothing here
 * follows an async call chain. Atlas only asks it whether a migration dry run
 * is under way, so what the rest of the app writes meanwhile is refused too.
 */
export class AsyncLocalStorage<T> {
	#store: T | undefined;

	getStore(): T | undefined {
		return this.#store;
	}

	run<R>(store: T, work: () => R): R {
		const before = this.#store;
		const restore = (): void => {
			this.#store = before;
		};
		this.#store = store;
		let result: R;
		try {
			result = work();
		} catch (error) {
			restore();
			throw error;
		}
		if (result instanceof Promise) result.then(restore, restore);
		else restore();
		return result;
	}
}

/** The bundler writes `NODE_ENV` in; an app has no other. */
export function environment(): Readonly<Record<string, string | undefined>> {
	try {
		return { NODE_ENV: process.env.NODE_ENV };
	} catch {
		return {};
	}
}

export function randomUUID(): string {
	return globalThis.crypto.randomUUID();
}

export function randomHex(bytes: number): string {
	const random = globalThis.crypto.getRandomValues(new Uint8Array(bytes));
	return Array.from(random, (byte) => byte.toString(16).padStart(2, "0")).join(
		"",
	);
}

const DIGITS =
	"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
const VALUES = new Map(Array.from(DIGITS, (digit, value) => [digit, value]));

export function bytesToBase64(bytes: Uint8Array): string {
	const digits: string[] = [];
	for (let at = 0; at < bytes.length; at += 3) {
		const left = bytes.length - at;
		const group =
			((bytes[at] ?? 0) << 16) |
			((bytes[at + 1] ?? 0) << 8) |
			(bytes[at + 2] ?? 0);
		digits.push(
			DIGITS.charAt(group >> 18),
			DIGITS.charAt((group >> 12) & 63),
			left > 1 ? DIGITS.charAt((group >> 6) & 63) : "=",
			left > 2 ? DIGITS.charAt(group & 63) : "=",
		);
	}
	return digits.join("");
}

/** As Node's `Buffer`: the URL alphabet too, and other characters skipped. */
export function base64ToBytes(base64: string): Uint8Array {
	const bytes: number[] = [];
	let held = 0;
	let bits = 0;
	for (const char of base64) {
		if (char === "=") break;
		const value = VALUES.get(char === "-" ? "+" : char === "_" ? "/" : char);
		if (value === undefined) continue;
		held = ((held << 6) | value) & 0xffff;
		bits += 6;
		if (bits >= 8) {
			bits -= 8;
			bytes.push((held >> bits) & 0xff);
		}
	}
	return Uint8Array.from(bytes);
}

// Through URI escapes, which are UTF-8: Hermes has no TextDecoder.

export function textToBase64(text: string): string {
	const bytes: number[] = [];
	const escaped = encodeURIComponent(text);
	for (let at = 0; at < escaped.length; at++) {
		if (escaped[at] === "%") {
			bytes.push(Number.parseInt(escaped.slice(at + 1, at + 3), 16));
			at += 2;
		} else {
			bytes.push(escaped.charCodeAt(at));
		}
	}
	return bytesToBase64(Uint8Array.from(bytes));
}

/** Throws a `URIError` on bytes that are not UTF-8. */
export function base64ToText(base64: string): string {
	return decodeURIComponent(
		Array.from(
			base64ToBytes(base64),
			(byte) => `%${byte.toString(16).padStart(2, "0")}`,
		).join(""),
	);
}

export function warn(error: Error): void {
	console.warn(error);
}
