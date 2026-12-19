"""Host for test_gateway_http.py: an actor that answers plain HTTP requests and records the
connection hooks they run."""

import asyncio
import hashlib
import json

from rivetkit import Actor, ActorOptions, ClientDisconnect, Registry, Response, UserError, action


class Echo(Actor):
    def __init__(self, ctx):
        super().__init__(ctx)
        self.released = asyncio.Event()
        self.uploaded = 0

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

    async def on_request(self, request):
        path = request.path
        if path == "/text":
            return Response("plain text")
        if path == "/user-error":
            raise UserError("refused", code="refused")
        if path == "/crash":
            raise RuntimeError("boom")
        if path == "/not-a-response":
            return {"not": "a response"}
        if path == "/slow":
            await asyncio.sleep(3)
            return Response()
        if path == "/stream":
            return Response(self._released_stream(), headers={"content-type": "text/plain"})
        if path == "/forever":
            return Response(self._forever(), headers={"content-type": "text/event-stream"})
        if path == "/broken":
            return Response(self._broken())
        if path == "/upload":
            return await self._upload(request)
        if path == "/whole":
            body = await request.body()
            return Response(json={"bytes": len(body), "sha256": hashlib.sha256(body).hexdigest()})
        return Response(
            json={
                "method": request.method,
                "path": path,
                "query": dict(request.query),
                "header": request.headers.get("x-test"),
                "body": await request.text(),
                "conn": self.ctx.conn.id,
            },
            status=201 if request.method == "POST" else 200,
            headers={"x-echo": "yes"},
        )

    async def _released_stream(self):
        yield "first\n"
        await asyncio.wait_for(self.released.wait(), 30)
        yield "last\n"

    async def _forever(self):
        try:
            while True:
                yield "data: tick\n\n"
                await asyncio.sleep(0.2)
        finally:
            await self._record("stream_closed", self.ctx.conn.id)

    async def _broken(self):
        yield "first\n"
        raise RuntimeError("the stream broke")

    async def _upload(self, request):
        """Reads the body as it arrives, counting it in `uploaded` for the test to watch."""
        digest = hashlib.sha256()
        try:
            async for chunk in request.stream():
                self.uploaded += len(chunk)
                digest.update(chunk)
        except ClientDisconnect:
            cut = {"bytes": self.uploaded, "aborted": request.signal.aborted}
            await self._record("upload_cut", json.dumps(cut))
            return Response(status=499)
        return Response(json={"bytes": self.uploaded, "sha256": digest.hexdigest()})

    async def _record(self, hook, value):
        await self.ctx.sql.execute("INSERT INTO hooks (hook, value) VALUES (?, ?)", hook, value)

    @action
    async def hooks(self):
        rows = await self.ctx.sql.execute("SELECT hook, value FROM hooks ORDER BY seq")
        return [[row["hook"], row["value"]] for row in rows]

    @action
    def release(self):
        self.released.set()

    @action
    def uploaded_bytes(self):
        return self.uploaded

    @action
    def sleep(self):
        self.ctx.sleep()


class Plain(Actor):
    @action
    def ping(self):
        return "pong"


registry = Registry()
registry.register("echo", Echo)
registry.register("slow_echo", Echo, options=ActorOptions(action_timeout=1))
registry.register("plain", Plain)
registry.start()
