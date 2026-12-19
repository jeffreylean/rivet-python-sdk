"""Host for test_gateway_client_raw.py: an actor that answers the client's plain requests and
WebSockets and records the params it was connected with."""

import json

from rivetkit import Actor, Registry, Response, UserError, action


class Echo(Actor):
    async def on_migrate(self, is_new):
        await self.ctx.sql.execute(
            "CREATE TABLE IF NOT EXISTS params (seq INTEGER PRIMARY KEY, params TEXT)"
        )

    async def on_before_connect(self, params):
        if params is not None:
            await self.ctx.sql.execute("INSERT INTO params (params) VALUES (?)", json.dumps(params))

    async def on_request(self, request):
        if request.path == "/refuse":
            return Response(json={"error": "refused"}, status=400)
        if request.path == "/fail":
            raise UserError("no", code="nope")
        return Response(
            json={
                "method": request.method,
                "path": request.path,
                "query": dict(request.query),
                "header": request.headers.get("x-test"),
                "body": await request.text(),
            },
            headers={"x-echo": "yes"},
        )

    async def on_websocket(self, websocket):
        async for message in websocket:
            if message == "close":
                await websocket.close(4000, "bye")
            else:
                await websocket.send(message)

    @action
    async def params_seen(self):
        rows = await self.ctx.sql.execute("SELECT params FROM params ORDER BY seq")
        return [json.loads(row["params"]) for row in rows]


registry = Registry()
registry.register("echo", Echo)
registry.start()
