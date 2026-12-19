"""Host for test_gateway_websocket.py: an actor that serves plain WebSockets and records the
connection hooks they run."""

import asyncio
import json

from rivetkit import Actor, Registry, UserError, action


class Echo(Actor):
    async def on_migrate(self, is_new):
        await self.ctx.sql.execute(
            "CREATE TABLE IF NOT EXISTS hooks "
            "(seq INTEGER PRIMARY KEY AUTOINCREMENT, hook TEXT NOT NULL, value TEXT)"
        )

    async def on_before_connect(self, params):
        if isinstance(params, dict) and params.get("reject"):
            raise UserError("this echo is closed", code="closed")
        await self._record("on_before_connect", json.dumps(params))

    async def on_connect(self, conn):
        await self._record("on_connect", conn.id)

    async def on_disconnect(self, conn):
        await self._record("on_disconnect", conn.id)

    async def on_websocket(self, websocket):
        request = websocket.request
        if request.path == "/return":
            return
        if request.path == "/raise":
            raise RuntimeError("boom")
        if request.path == "/close":
            await websocket.close(4000, "bye")
            return
        if request.path == "/push":
            # Sends without reading, until a send finds the socket closed.
            while True:
                await websocket.send("tick")
                await asyncio.sleep(0.05)
        if request.path == "/info":
            # Sent before the first read.
            info = {
                "path": request.path,
                "query": dict(request.query),
                "header": request.headers.get("x-test"),
                "conn": self.ctx.conn.id,
            }
            await websocket.send(json.dumps(info))
        async for message in websocket:
            await websocket.send(message)
        close = [self.ctx.conn.id, websocket.close_code, websocket.close_reason]
        await self._record("closed", json.dumps(close))

    async def _record(self, hook, value):
        await self.ctx.sql.execute("INSERT INTO hooks (hook, value) VALUES (?, ?)", hook, value)

    @action
    async def hooks(self):
        rows = await self.ctx.sql.execute("SELECT hook, value FROM hooks ORDER BY seq")
        return [[row["hook"], row["value"]] for row in rows]

    @action
    async def kick(self, conn_id):
        await self.ctx.conns[conn_id].disconnect("kicked")

    @action
    def request_sleep(self):
        self.ctx.sleep()


class Plain(Actor):
    @action
    def ping(self):
        return "pong"


registry = Registry()
registry.register("echo", Echo)
registry.register("plain", Plain)
registry.start()
