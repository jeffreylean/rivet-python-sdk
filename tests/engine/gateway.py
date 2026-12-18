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
from collections.abc import Callable
from pathlib import Path
from typing import Any

import cbor2

PORT = int(os.environ.get("RIVET_RUN_ENGINE_PORT", "6420"))
BASE_URL = f"http://127.0.0.1:{PORT}"
TOKEN = "default"


class Host:
    """One host script process. `restart()` stops it cleanly and starts it again."""

    def __init__(self, script: Path) -> None:
        self.script = script
        self.process: subprocess.Popen[bytes] | None = None

    def start(self) -> None:
        self.process = subprocess.Popen([sys.executable, str(self.script)], env=os.environ.copy())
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
        assert code == 0, f"{self.script.name} exited with {code} after SIGINT"

    def restart(self) -> None:
        self.stop()
        self.start()


def query(key: str, input: Any = None) -> str:
    """The `rvt-*` query that gets or creates the actor with `key`. `input` reaches `on_create`
    when the request creates the actor."""
    params = {
        "rvt-namespace": "default",
        "rvt-method": "getOrCreate",
        "rvt-key": key,
        "rvt-pool": "default",
    }
    if input is not None:
        # The gateway takes CBOR in URL-safe base64 without padding.
        params["rvt-input"] = base64.urlsafe_b64encode(cbor2.dumps(input)).rstrip(b"=").decode()
    return urllib.parse.urlencode(params)


def call(
    actor: str, action: str, key: str, *args: Any, input: Any = None, params: Any = None
) -> tuple[int, Any]:
    """Calls an action through the gateway. Returns the HTTP status and the decoded body.

    `input` reaches `on_create` when this call creates the actor. `params` are the connection
    params `on_before_connect` gets.
    """
    headers = {"x-rivet-token": TOKEN, "content-type": "application/json"}
    if params is not None:
        headers["x-rivet-conn-params"] = json.dumps(params)
    request = urllib.request.Request(
        f"{BASE_URL}/gateway/{actor}/action/{action}?{query(key, input)}",
        data=json.dumps({"args": list(args)}).encode(),
        headers=headers,
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            return response.status, json.loads(response.read())
    except urllib.error.HTTPError as error:
        return error.code, json.loads(error.read())


def eventually(check: Callable[[], Any], timeout: float = 30) -> Any:
    """Calls `check` until it returns a truthy value and returns that value. Fails after
    `timeout` seconds, for engine work that settles in the background."""
    deadline = time.monotonic() + timeout
    while not (result := check()):
        if time.monotonic() > deadline:
            raise AssertionError(f"no truthy result within {timeout} s; the last was {result!r}")
        time.sleep(0.25)
    return result
