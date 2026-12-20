"""WebSocket clients for the gateway: `Connection` speaks its JSON connection protocol, as
`docs/api/content/gateway/connect.mdx` in Rivet's repository describes it, and `RawSocket`
reaches an actor's `on_websocket`."""

from __future__ import annotations

import json
import urllib.parse
from contextlib import ExitStack
from typing import Any, TypeVar

from gateway import POOL, PORT, TOKEN, actor_path, query
from websockets.exceptions import ConnectionClosed
from websockets.sync.client import connect

_S = TypeVar("_S", bound="_Socket")


class _Socket:
    """A WebSocket to the gateway at `path`, with the token and, unless None, the connection
    params in its subprotocols. Close it with `close()` or a `with` block."""

    def __init__(self, path: str, subprotocols: list[str], params: Any) -> None:
        subprotocols = [*subprotocols, f"rivet_token.{TOKEN}"]
        if params is not None:
            encoded = urllib.parse.quote(json.dumps(params), safe="")
            subprotocols.append(f"rivet_conn_params.{encoded}")
        # websockets wants its client entered as a context manager. The stack keeps it open
        # until `close`.
        self._open = ExitStack()
        self._ws = self._open.enter_context(
            connect(
                f"ws://127.0.0.1:{PORT}{path}",
                subprotocols=subprotocols,
                proxy=None,
                open_timeout=60,
            )
        )

    def __enter__(self: _S) -> _S:
        return self

    def __exit__(self, *exc_info: Any) -> None:
        self.close()

    def close(self, code: int = 1000, reason: str = "") -> None:
        self._ws.close(code, reason)
        self._open.close()

    def closed(self, timeout: float = 30) -> tuple[int | None, str | None]:
        """Waits for the server to close the socket and returns the close code and reason. A
        message that arrives first fails."""
        try:
            message = self._ws.recv(timeout)
        except ConnectionClosed:
            return self._ws.close_code, self._ws.close_reason
        raise AssertionError(f"expected the socket to close, got {message}")


class Connection(_Socket):
    """One client connection to the actor with `key` in `pool`."""

    def __init__(self, actor: str, key: str, *, params: Any = None, pool: str = POOL) -> None:
        super().__init__(
            f"/gateway/{actor}/connect?{query(key, pool=pool)}",
            ["rivet", "rivet_encoding.json"],
            params,
        )
        self._last_id = 0

    def receive(self, timeout: float = 30) -> tuple[str, dict[str, Any]]:
        """The next message, as its tag and value: `Init`, `ActionResponse`, `Event` or
        `Error`. Raises `ConnectionClosed` when the socket closes first."""
        body = json.loads(self._ws.recv(timeout))["body"]
        return body["tag"], body["val"]

    def init(self) -> dict[str, Any]:
        """Reads `Init`, which the server sends first, and keeps its `connectionId` as `id`."""
        tag, val = self.receive()
        assert tag == "Init", (tag, val)
        self.id: str = val["connectionId"]
        return val

    def call(self, action: str, *args: Any) -> tuple[str, dict[str, Any]]:
        """Sends an `ActionRequest`. The next message must answer it: it is returned, an
        `ActionResponse` or an `Error`."""
        self._last_id += 1
        self._send("ActionRequest", {"id": self._last_id, "name": action, "args": list(args)})
        tag, val = self.receive()
        answered = val.get("id") if tag == "ActionResponse" else val.get("actionId")
        assert tag in ("ActionResponse", "Error") and _integer(answered) == self._last_id, (
            tag,
            val,
        )
        return tag, val

    def output(self, action: str, *args: Any) -> Any:
        """The output of an action that must succeed."""
        tag, val = self.call(action, *args)
        assert tag == "ActionResponse", val
        return val["output"]

    def subscribe(self, event: str, subscribe: bool = True) -> None:
        """Sends a `SubscriptionRequest`. The server does not acknowledge it."""
        self._send("SubscriptionRequest", {"eventName": event, "subscribe": subscribe})

    def _send(self, tag: str, val: dict[str, Any]) -> None:
        self._ws.send(json.dumps({"body": {"tag": tag, "val": val}}))


class RawSocket(_Socket):
    """A plain WebSocket to the `on_websocket` of the actor with `key` in `pool`; `path`
    follows `/websocket`."""

    def __init__(
        self, actor: str, key: str, path: str = "", *, params: Any = None, pool: str = POOL
    ) -> None:
        super().__init__(actor_path(actor, key, "websocket", path, pool), ["rivet"], params)

    def send(self, message: str | bytes) -> None:
        self._ws.send(message)

    def recv(self, timeout: float = 30) -> str | bytes:
        """The next message. Raises `ConnectionClosed` when the socket closes first."""
        return self._ws.recv(timeout)


def _integer(value: Any) -> Any:
    """An id as the server writes it: a JSON number, or core's `["$BigInt", "<digits>"]`."""
    if isinstance(value, list) and len(value) == 2 and value[0] == "$BigInt":
        return int(value[1])
    return value
