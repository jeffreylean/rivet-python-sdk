// The TypeScript twin of tests/parity/python_host.py, on rivetkit 3.1.4. It joins the engine at
// RIVET_ENDPOINT in the pool RIVET_POOL, which tests/parity/conftest.py sets, and prints
// READY once the engine routes to it.
import { actor, setup, UserError } from "rivetkit";

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

async function* chunks(): AsyncGenerator<Uint8Array> {
	const encoder = new TextEncoder();
	for (const chunk of ["first\n", "second\n", "third\n"]) {
		yield encoder.encode(chunk);
		await sleep(50);
	}
}

function stream(): ReadableStream<Uint8Array> {
	const source = chunks();
	return new ReadableStream({
		async pull(controller) {
			const next = await source.next();
			if (next.done) controller.close();
			else controller.enqueue(next.value);
		},
	});
}

const twin = actor({
	options: { actionTimeout: 1000 },
	onBeforeConnect: (_c, params: any) => {
		if (params?.reject) {
			throw new UserError("this twin is closed", {
				code: "closed",
				metadata: { reason: params.reject },
			});
		}
		if (params?.crash) {
			throw new Error("secret-detail-7f3a");
		}
	},
	onRequest: async (c, request) => {
		const url = new URL(request.url);
		switch (url.pathname) {
			case "/text":
				return new Response("plain text");
			case "/json":
				return Response.json({ a: [1, 2], b: null });
			case "/bytes":
				return new Response(new Uint8Array([0, 1, 255]), {
					headers: { "content-type": "application/octet-stream" },
				});
			case "/teapot":
				return new Response("short and stout", {
					status: 418,
					headers: { "content-type": "text/plain", "x-twin": "teapot" },
				});
			case "/empty":
				return new Response(null, { status: 204 });
			case "/stream":
				return new Response(stream(), {
					headers: { "content-type": "text/plain" },
				});
			case "/user-error":
				throw new UserError("refused", { code: "refused", metadata: { path: "/user-error" } });
			case "/crash":
				throw new Error("secret-detail-7f3a");
			case "/slow":
				await sleep(3000);
				return new Response("late");
		}
		return new Response(
			JSON.stringify({
				method: request.method,
				path: url.pathname,
				query: Object.fromEntries(url.searchParams),
				header: request.headers.get("x-test"),
				body: await request.text(),
				params: c.conn.params ?? null,
			}),
			{
				status: request.method === "POST" ? 201 : 200,
				headers: { "content-type": "application/json", "x-echo": "yes" },
			},
		);
	},
	actions: {
		sdk: () => "typescript",
		echo: (_c, ...args: unknown[]) => args,
		nothing: () => {},
		refuse: (_c, amount: unknown) => {
			throw new UserError("amount must be positive", {
				code: "bad_amount",
				metadata: { amount },
			});
		},
		explode: () => {
			throw new Error("secret-detail-7f3a");
		},
		params: (c) => c.conn.params ?? null,
		slow: async () => {
			await sleep(3000);
			return "late";
		},
		shout: (c, event: string, ...args: unknown[]) => {
			c.broadcast(event, ...args);
			return args.length;
		},
	},
});

const registry = setup({ use: { "twin-ts": twin } });
await registry.startAndWait();
console.log("READY");
