/** The pid, host and process identity a token names, for the tokens that carry them. */
export function readLockToken(
	token: string,
): { pid: number; host: string; identity: string | undefined } | undefined {
	const matched = /^(\d+)@([^/]*)\/(?:([0-9a-f-]{36}:\d+)\/)?/.exec(token);
	if (matched === null) return undefined;
	const [, pid, host, identity] = matched;
	if (pid === undefined || host === undefined) return undefined;
	return { pid: Number(pid), host, identity };
}
