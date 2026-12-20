"""Differential tests: the TypeScript SDK and this one, side by side on one local engine.

They run only with `RIVETKIT_PARITY_TEST=1`, and then need `RIVETKIT_STORAGE_PATH` as the engine
tests do, Node 24.5 or later, and `npm ci` run in tests/parity/ts_host. The Python host starts
the engine on ports 6420 and 6421, and the TypeScript host joins it in a pool of its own.
"""

from __future__ import annotations

import os
import signal
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path

import pytest

HERE = Path(__file__).parent
sys.path.insert(0, str(HERE.parent / "engine"))

from gateway import Host  # noqa: E402
from hosts import start_typescript_host  # noqa: E402

ENABLED = os.environ.get("RIVETKIT_PARITY_TEST") == "1"

if ENABLED and not os.environ.get("RIVETKIT_STORAGE_PATH"):
    raise pytest.UsageError("parity tests need RIVETKIT_STORAGE_PATH set to a scratch directory")


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    if ENABLED:
        return
    skip = pytest.mark.skip(reason="set RIVETKIT_PARITY_TEST=1 to run the differential tests")
    for item in items:
        if HERE in item.path.parents:
            item.add_marker(skip)


@pytest.fixture(scope="session")
def twins() -> Iterator[None]:
    python = Host(HERE / "python_host.py")
    python.start()
    try:
        typescript = start_typescript_host()
        try:
            yield
        finally:
            typescript.send_signal(signal.SIGINT)
            try:
                typescript.wait(timeout=30)
            except subprocess.TimeoutExpired:
                typescript.kill()
                raise
    finally:
        python.stop()
