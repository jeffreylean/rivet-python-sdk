"""Starting the TypeScript side: the host of the TypeScript twin, and the TypeScript client."""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import threading
from pathlib import Path

from differential import TYPESCRIPT
from gateway import BASE_URL

TS_HOST = Path(__file__).parent / "ts_host"


def node(script: str, *args: str) -> subprocess.Popen[str]:
    """Starts `script` of the TypeScript host's package with Node, pointed at the engine, with
    its stdout piped."""
    if shutil.which("node") is None or not (TS_HOST / "node_modules").exists():
        raise RuntimeError("parity tests need Node and `npm ci` in tests/parity/ts_host")
    env = {**os.environ, "RIVET_ENDPOINT": BASE_URL, "RIVET_POOL": TYPESCRIPT.pool}
    return subprocess.Popen(
        ["node", script, *args], cwd=TS_HOST, env=env, stdout=subprocess.PIPE, text=True
    )


def start_typescript_host() -> subprocess.Popen[str]:
    process = node("host.ts")
    assert process.stdout is not None
    ready = threading.Event()

    def read() -> None:
        assert process.stdout is not None
        for line in process.stdout:
            sys.stdout.write(f"[ts host] {line}")
            if line.strip() == "READY":
                ready.set()

    threading.Thread(target=read, daemon=True).start()
    if not ready.wait(120):
        process.kill()
        raise TimeoutError("the TypeScript host did not join the engine within 120 s")
    return process
