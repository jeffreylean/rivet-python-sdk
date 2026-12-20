"""Talking to the engine: the host process and action calls through the gateway."""

from __future__ import annotations

import base64
import json
import os
import signal
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

import cbor2

PORT = int(os.environ.get("RIVET_RUN_ENGINE_PORT", "6420"))
BASE_URL = f"http://127.0.0.1:{PORT}"
TOKEN = "default"
POOL = "default"


class Host:
    """One host script process. `restart()` stops it cleanly and starts it again. `env` is laid
    over this process's environment for the host."""

    def __init__(self, script: Path, env: Mapping[str, str] | None = None) -> None:
        self.script = script
        self.env = dict(env or {})
        self.process: subprocess.Popen[bytes] | None = None

    def start(self) -> None:
        self.process = subprocess.Popen(
            [sys.executable, str(self.script)], env={**os.environ, **self.env}
        )
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            if self.process.poll() is not None:
                raise RuntimeError(f"{self.script.name} exited with {self.process.returncode}")
            try:
                with urllib.request.urlopen(f"{BASE_URL}/health", timeout=2) as response:
                    if response.status == 200:
                        return
            except OSError:
                pass
            time.sleep(0.5)
        self.process.kill()
        raise TimeoutError(f"{BASE_URL}/health did not return 200 within 120 s")

    def stop(self) -> None:
        assert self.process is not None
        self.process.send_signal(signal.SIGINT)
        try:
            code = self.process.wait(timeout=30)
        except subprocess.TimeoutExpired:
            self.process.kill()
            raise
        finally:
            self.process = None
        assert code == -signal.SIGINT, f"{self.script.name} exited with {code} after SIGINT"

    def restart(self) -> None:
        self.stop()
        self.start()


def query(key: str, input: Any = None, pool: str = POOL) -> str:
    """The `rvt-*` query that gets or creates the actor with `key` in `pool`. `input` reaches
    `on_create` when the request creates the actor."""
    params = {
        "rvt-namespace": "default",
        "rvt-method": "getOrCreate",
        "rvt-key": key,
        "rvt-pool": pool,
    }
    if input is not None:
        # The gateway takes CBOR in URL-safe base64 without padding.
        params["rvt-input"] = base64.urlsafe_b64encode(cbor2.dumps(input)).rstrip(b"=").decode()
    return urllib.parse.urlencode(params)


def post_action(
    actor: str,
    action: str,
    key: str,
    body: bytes,
    *,
    input: Any = None,
    params: Any = None,
    headers: Mapping[str, str] | None = None,
    pool: str = POOL,
) -> tuple[int, dict[str, str], bytes]:
    """Posts `body` to `action` as it is. Returns the status, the headers with lowercase names,
    and the body."""
    sent = {"x-rivet-token": TOKEN, **(headers or {})}
    if params is not None:
        sent["x-rivet-conn-params"] = json.dumps(params)
    request = urllib.request.Request(
        f"{BASE_URL}/gateway/{actor}/action/{action}?{query(key, input, pool)}",
        data=body,
        headers=sent,
        method="POST",
    )
    return _read(lambda: urllib.request.urlopen(request, timeout=60))


def call(
    actor: str,
    action: str,
    key: str,
    *args: Any,
    input: Any = None,
    params: Any = None,
    headers: Mapping[str, str] | None = None,
) -> tuple[int, Any]:
    status, _, body = post_action(
        actor,
        action,
        key,
        json.dumps({"args": list(args)}).encode(),
        input=input,
        params=params,
        headers={"content-type": "application/json", **(headers or {})},
    )
    return status, json.loads(body)


def actor_path(actor: str, key: str, route: str, path: str = "/", pool: str = POOL) -> str:
    """The gateway path of `route`, `request` or `websocket`, on the actor with `key` in
    `pool`, then `path`. A query in `path` goes beside the `rvt-*` query."""
    separator = "&" if "?" in path else "?"
    return f"/gateway/{actor}/{route}{path}{separator}{query(key, pool=pool)}"


def open_request(
    actor: str,
    key: str,
    path: str = "/",
    *,
    method: str = "GET",
    headers: dict[str, str] | None = None,
    body: bytes | None = None,
    params: Any = None,
    pool: str = POOL,
) -> Any:
    """Sends a plain request and returns the response unread, for a streamed body: a
    `http.client.HTTPResponse` to close, or use in a `with` block. An error status raises
    `urllib.error.HTTPError`, which is a response too."""
    sent = {"x-rivet-token": TOKEN, **(headers or {})}
    if params is not None:
        sent["x-rivet-conn-params"] = json.dumps(params)
    request = urllib.request.Request(
        BASE_URL + actor_path(actor, key, "request", path, pool),
        data=body,
        headers=sent,
        method=method,
    )
    return urllib.request.urlopen(request, timeout=60)


def fetch(
    actor: str, key: str, path: str = "/", **kwargs: Any
) -> tuple[int, dict[str, str], bytes]:
    """Sends a plain request to the actor's `on_request`, with the options of `open_request`.
    Returns the status, the headers with lowercase names, and the body."""
    return _read(lambda: open_request(actor, key, path, **kwargs))


def _read(send: Callable[[], Any]) -> tuple[int, dict[str, str], bytes]:
    try:
        response = send()
    except urllib.error.HTTPError as error:
        response = error
    with response:
        headers = {name.lower(): value for name, value in response.headers.items()}
        return response.status, headers, response.read()


def eventually(check: Callable[[], Any], timeout: float = 30) -> Any:
    """Calls `check` until it returns a truthy value and returns that value. Fails after
    `timeout` seconds, for engine work that settles in the background."""
    deadline = time.monotonic() + timeout
    while not (result := check()):
        if time.monotonic() > deadline:
            raise AssertionError(f"no truthy result within {timeout} s; the last was {result!r}")
        time.sleep(0.25)
    return result
