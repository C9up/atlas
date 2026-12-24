import type { Exception } from "@c9up/flare";

/** Builds the error a refused name or path raises, from its message. */
export type InvalidPathError = (message: string) => Exception;

/**
 * Throw if `name` contains characters that could escape a filename context
 * (path separators, quotes, backticks) or include a directory-walk sequence
 * (`..`). Does NOT check extension or existence — that's the caller's job.
 */
export function assertSafeName(
	name: string,
	invalid: InvalidPathError,
	kind: string,
): void {
	if (/[/\\'";`]/.test(name) || name.includes("..")) {
		throw invalid(`Invalid ${kind} name: ${name}`);
	}
}
