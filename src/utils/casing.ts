/** Convert snake_case to camelCase. */
export function snakeToCamel(s: string): string {
	return remembered(camelOf, s, (name) =>
		name.replace(/_([a-z])/g, (_, c: string) => c.toUpperCase()),
	);
}

/** Convert camelCase or PascalCase to snake_case (no leading underscore). */
export function camelToSnake(s: string): string {
	return remembered(snakeOf, s, (name) =>
		name.replace(/[A-Z]/g, (c, i) =>
			i === 0 ? c.toLowerCase() : `_${c.toLowerCase()}`,
		),
	);
}

/**
 * A model converts the same few column names for every repository and row.
 * Bounded, because a name can also be an alias a query made up.
 */
const MAX_NAMES = 2000;
const camelOf = new Map<string, string>();
const snakeOf = new Map<string, string>();

function remembered(
	known: Map<string, string>,
	name: string,
	convert: (name: string) => string,
): string {
	const found = known.get(name);
	if (found !== undefined) return found;
	const converted = convert(name);
	if (known.size < MAX_NAMES) known.set(name, converted);
	return converted;
}
