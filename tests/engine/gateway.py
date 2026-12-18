"""Talking to the engine: the host process and action calls through the gateway."""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

PORT = int(os.environ.get("RIVET_RUN_ENGINE_PORT", "6420"))
BASE_URL = f"http://127.0.0.1:{PORT}"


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


def call(actor: str, action: str, key: str, *args: Any) -> tuple[int, Any]:
    """Calls an action through the gateway. Returns the HTTP status and the decoded body."""
    query = urllib.parse.urlencode(
        {
            "rvt-namespace": "default",
            "rvt-method": "getOrCreate",
            "rvt-key": key,
            "rvt-pool": "default",
        }
    )
    request = urllib.request.Request(
        f"{BASE_URL}/gateway/{actor}/action/{action}?{query}",
        data=json.dumps({"args": list(args)}).encode(),
        headers={"x-rivet-token": "default", "content-type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            return response.status, json.loads(response.read())
    except urllib.error.HTTPError as error:
        return error.code, json.loads(error.read())
