// Usage: node client.ts <actor> <pool> <encoding>
// Runs the client scenarios of tests/parity/test_clients.py with the TypeScript client against
// one twin, and prints what each returned or threw as one JSON object. The Python client runs
// the same scenarios in test_clients.py.
import { createClient } from "rivetkit/client";

const [actor, pool, encoding] = process.argv.slice(2);
const client = createClient({
	endpoint: process.env.RIVET_ENDPOINT,
	poolName: pool,
	encoding: encoding as "json" | "cbor" | "bare",
}) as any;

const handle = (params?: unknown) =>
	client[actor].getOrCreate(crypto.randomUUID(), params === undefined ? {} : { params });

const VALUES: unknown[] = [
	new Uint8Array([0, 1, 255]),
	2n ** 70n,
	-(2n ** 64n),
	new Set([1, 2, 3]),
	{ a: [{ b: [1, 2] }], $key: "v" },
	2 ** 40,
	1.5,
	"text",
	true,
	null,
	undefined,
];
// JSON carries neither a map nor a date.
const BINARY_ONLY: unknown[] = [new Map<unknown, unknown>([[1, "one"], ["two", [2]]]), new Date(1700000000123)];
const values = encoding === "json" ? VALUES : [...VALUES, ...BINARY_ONLY];

// A value as JSON that keeps its JavaScript type.
function describe(value: unknown): unknown {
	if (value === undefined) return { undefined: true };
	if (value === null || typeof value === "string" || typeof value === "boolean") return value;
	if (typeof value === "number") return { number: String(value) };
	if (typeof value === "bigint") return { bigint: value.toString() };
	if (value instanceof Uint8Array) return { Uint8Array: Buffer.from(value).toString("hex") };
	if (value instanceof ArrayBuffer) return { ArrayBuffer: Buffer.from(value).toString("hex") };
	if (value instanceof Date) return { Date: value.toISOString() };
	if (value instanceof Set) return { Set: [...value].map(describe) };
	if (value instanceof Map) return { Map: [...value].map(([k, v]) => [describe(k), describe(v)]) };
	if (Array.isArray(value)) return value.map(describe);
	if (value instanceof Error) {
		const error = value as any;
		return {
			error: error.constructor.name,
			group: error.group,
			code: error.code,
			message: error.message,
			metadata: describe(error.metadata),
		};
	}
	if (typeof value === "object") {
		return { object: Object.entries(value).map(([k, v]) => [k, describe(v)]) };
	}
	return { other: String(value) };
}

function within<T>(promise: Promise<T>, ms = 10_000): Promise<T> {
	return Promise.race([
		promise,
		new Promise<T>((_, reject) => setTimeout(() => reject(new Error(`no answer within ${ms} ms`)), ms)),
	]);
}

async function attempt(run: () => Promise<unknown>): Promise<unknown> {
	try {
		return { returned: describe(await within(run())) };
	} catch (error) {
		return { raised: describe(error) };
	}
}

async function connection(): Promise<unknown> {
	const conn = handle({ who: "conn" }).connect();
	try {
		const event = new Promise((resolve) => conn.on("news", (...args: unknown[]) => resolve(args)));
		return {
			echo: await conn.echo(...values),
			params: await conn.params(),
			shout: await conn.shout("news", 1, new Uint8Array([7])),
			event: await within(event),
		};
	} finally {
		await conn.dispose();
	}
}

async function refusedConnection(): Promise<unknown> {
	const conn = handle({ reject: "no entry" }).connect();
	try {
		return await conn.params();
	} finally {
		await conn.dispose();
	}
}

const SCENARIOS: Record<string, () => Promise<unknown>> = {
	values: () => handle().echo(...values),
	"dollar-array": () => handle().echo(["$USD", 5]),
	"returns-nothing": () => handle().nothing(),
	"user-error": () => handle().refuse(-3),
	"unknown-action": () => handle().missing(),
	"internal-error": () => handle().explode(),
	"conn-params": () => handle({ token: "abc", n: 1 }).params(),
	"conn-refused": () => handle({ reject: "no entry" }).params(),
	"action-timeout": () => handle().slow(),
	connection,
	"connection-refused": refusedConnection,
};

const results: Record<string, unknown> = {};
for (const [name, run] of Object.entries(SCENARIOS)) {
	results[name] = await attempt(run);
}
await client.dispose();
console.log(`RESULT ${JSON.stringify(results)}`);
