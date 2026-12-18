"""Echo. Plain HTTP and WebSockets, with no actions: `on_request` answers each request with its
method and path as JSON, and streams three server-sent events on `/ticks`. `on_websocket` sends
each message back.

Run it with `python examples/echo.py`; README.md shows how to call it.
"""

import asyncio

from rivetkit import Actor, Registry, Response


class Echo(Actor):
    tick_interval = 1.0
    """Seconds between two ticks of `/ticks`."""

    async def on_request(self, request):
        if request.path == "/ticks":
            return Response(
                self._ticks(),
                headers={"content-type": "text/event-stream", "cache-control": "no-cache"},
            )
        return Response(json={"method": request.method, "path": request.path})

    async def _ticks(self):
        for n in range(1, 4):
            if n > 1:
                await asyncio.sleep(self.tick_interval)
            yield f"data: tick {n}\n\n"

    async def on_websocket(self, websocket):
        async for message in websocket:
            await websocket.send(message)


registry = Registry()
registry.register("echo", Echo)

if __name__ == "__main__":
    registry.start()
