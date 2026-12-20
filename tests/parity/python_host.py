"""The Python twin of tests/parity/ts_host/host.ts. Each actor here does what its twin there
does, written as a Python user would write it."""

import asyncio

from rivetkit import Actor, ActorOptions, Registry, Response, UserError, action


async def chunks():
    for chunk in ["first\n", "second\n", "third\n"]:
        yield chunk
        await asyncio.sleep(0.05)


class Twin(Actor):
    async def on_before_connect(self, params):
        if isinstance(params, dict) and params.get("reject"):
            raise UserError(
                "this twin is closed", code="closed", metadata={"reason": params["reject"]}
            )
        if isinstance(params, dict) and params.get("crash"):
            raise RuntimeError("secret-detail-7f3a")

    async def on_request(self, request):
        path = request.path
        if path == "/text":
            return Response("plain text")
        if path == "/json":
            return Response(json={"a": [1, 2], "b": None})
        if path == "/bytes":
            return Response(b"\x00\x01\xff", headers={"content-type": "application/octet-stream"})
        if path == "/teapot":
            return Response(
                "short and stout",
                status=418,
                headers={"content-type": "text/plain", "x-twin": "teapot"},
            )
        if path == "/empty":
            return Response(status=204)
        if path == "/stream":
            return Response(chunks(), headers={"content-type": "text/plain"})
        if path == "/user-error":
            raise UserError("refused", code="refused", metadata={"path": "/user-error"})
        if path == "/crash":
            raise RuntimeError("secret-detail-7f3a")
        if path == "/slow":
            await asyncio.sleep(3)
            return Response("late")
        return Response(
            json={
                "method": request.method,
                "path": path,
                "query": dict(request.query),
                "header": request.headers.get("x-test"),
                "body": await request.text(),
                "params": self.ctx.conn.params,
            },
            status=201 if request.method == "POST" else 200,
            headers={"x-echo": "yes"},
        )

    @action
    def sdk(self):
        return "python"

    @action
    def echo(self, *args):
        return list(args)

    @action
    def nothing(self):
        pass

    @action
    def refuse(self, amount):
        raise UserError("amount must be positive", code="bad_amount", metadata={"amount": amount})

    @action
    def explode(self):
        raise ValueError("secret-detail-7f3a")

    @action
    def params(self):
        return self.ctx.conn.params

    @action
    async def slow(self):
        await asyncio.sleep(3)
        return "late"

    @action
    def shout(self, event, *args):
        self.ctx.broadcast(event, *args)
        return len(args)


registry = Registry()
registry.register("twin-py", Twin, options=ActorOptions(action_timeout=1))
registry.start()
