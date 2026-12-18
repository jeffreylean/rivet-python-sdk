"""Engine tests: a real host process behind a real Rivet engine.

They run only with `RIVETKIT_ENGINE_TEST=1`, and then refuse to run without
`RIVETKIT_STORAGE_PATH`, so the engine never writes to the default storage path. Each test
module names its host script in `HOST_SCRIPT`; the host runs once per module.
"""

from __future__ import annotations

import os
import uuid
from pathlib import Path

import pytest
from gateway import Host

ENABLED = os.environ.get("RIVETKIT_ENGINE_TEST") == "1"
HOSTS = Path(__file__).parent / "hosts"

if ENABLED and not os.environ.get("RIVETKIT_STORAGE_PATH"):
    raise pytest.UsageError("engine tests need RIVETKIT_STORAGE_PATH set to a scratch directory")


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    if ENABLED:
        return
    skip = pytest.mark.skip(reason="set RIVETKIT_ENGINE_TEST=1 to run engine tests")
    here = Path(__file__).parent
    for item in items:
        if here in item.path.parents:
            item.add_marker(skip)


@pytest.fixture(scope="module")
def host(request: pytest.FixtureRequest):
    host = Host(HOSTS / request.module.HOST_SCRIPT)
    host.start()
    yield host
    host.stop()


@pytest.fixture
def key() -> str:
    """A fresh actor key, so no two tests share an actor."""
    return uuid.uuid4().hex
