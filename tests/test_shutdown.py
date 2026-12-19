"""How a registry shuts down: the grace period, cancellation of `serve()`, and the signals and
exit status of `start()`. A fake native registry stands in for core, so actors "drain" for as
long as a test says."""

from __future__ import annotations

import asyncio
import logging
import signal
import subprocess
import sys
import textwrap
import time
import types
from datetime import timedelta
from pathlib import Path

import pytest
from fakes import FakeNativeRegistry

from rivetkit import Registry

FAKE_NATIVE = f"""
import asyncio, math, sys, types
sys.path.insert(0, {str(Path(__file__).parent)!r})
import rivetkit.registry
from fakes import FakeNativeRegistry


class Native(FakeNativeRegistry):
    async def serve(self, config, on_active_actor_count):
        print("serving", file=sys.stderr, flush=True)
        await super().serve(config, on_active_actor_count)
        print("drained", file=sys.stderr, flush=True)


async def shutdown_telemetry():
    pass


def use(drain, budget=None):
    Native.drain, Native.budget = drain, budget
    rivetkit.registry._native = types.SimpleNamespace(
        Registry=Native, shutdown_telemetry=shutdown_telemetry
    )
"""


@pytest.fixture
def native(monkeypatch):
    """The fake native registry in this process. Set `drain` and `budget` on it."""

    class Native(FakeNativeRegistry):
        pass

    monkeypatch.setattr("rivetkit.registry._native", types.SimpleNamespace(Registry=Native))
    return Native


def timed(main):
    start = time.monotonic()
    result = asyncio.run(main())
    return result, time.monotonic() - start


def test_serve_returns_once_the_actors_stopped(native):
    native.drain, native.budget = 0.1, 60.0

    async def main():
        registry = Registry(endpoint="https://h.example")
        serving = asyncio.ensure_future(registry.serve())
        await asyncio.sleep(0.05)
        registry.shutdown()
        await serving

    assert timed(main)[1] < 5


def test_serve_returns_after_the_engine_budget_when_actors_do_not_stop(native, caplog):
    native.drain, native.budget = float("inf"), 0.3

    async def main():
        registry = Registry(endpoint="https://h.example")
        serving = asyncio.ensure_future(registry.serve())
        await asyncio.sleep(0.05)
        registry.shutdown()
        await serving

    _, elapsed = timed(main)
    assert 0.3 <= elapsed < 5
    [warning] = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert "grace period" in warning.getMessage() and warning.grace_period == 0.3


@pytest.mark.parametrize("period", [1, 1.0, timedelta(seconds=1)])
def test_shutdown_grace_period_wins_over_the_engine_budget(native, period):
    native.drain, native.budget = float("inf"), 600.0

    async def main():
        registry = Registry(endpoint="https://h.example", shutdown_grace_period=period)
        serving = asyncio.ensure_future(registry.serve())
        await asyncio.sleep(0.05)
        registry.shutdown()
        await serving

    assert 1 <= timed(main)[1] < 5


@pytest.mark.parametrize("period", [0.5, 0, float("inf"), float("nan"), "5", True])
def test_shutdown_grace_period_is_at_least_one_second(period):
    with pytest.raises(ValueError, match="shutdown_grace_period"):
        Registry(shutdown_grace_period=period)


def test_cancelling_serve_shuts_down_and_waits_for_the_actors(native):
    native.drain, native.budget = 0.2, 60.0

    async def main():
        registry = Registry(endpoint="https://h.example")
        serving = asyncio.ensure_future(registry.serve())
        await asyncio.sleep(0.05)
        serving.cancel()
        with pytest.raises(asyncio.CancelledError):
            await serving
        return registry._native.events

    assert timed(main)[0] == ["serving", "drained"]


def test_cancelling_serve_waits_at_most_the_grace_period(native):
    native.drain, native.budget = float("inf"), 0.2

    async def main():
        serving = asyncio.ensure_future(Registry(endpoint="https://h.example").serve())
        await asyncio.sleep(0.05)
        serving.cancel()
        with pytest.raises(asyncio.CancelledError):
            await serving

    assert timed(main)[1] < 5


def run_host(code: str, signals: list[signal.Signals], delay=0.0) -> tuple[int, str, float]:
    """Starts a host that runs `code` after the fake native's setup, sends `signals` once it
    serves and `delay` seconds passed, 0.2 s apart, and returns its exit status, its stderr and
    how long it took to end after the first signal."""
    script = FAKE_NATIVE + textwrap.dedent(code)
    process = subprocess.Popen([sys.executable, "-c", script], stderr=subprocess.PIPE, text=True)
    assert process.stderr is not None
    assert process.stderr.readline() == "serving\n"
    time.sleep(delay)
    start = time.monotonic()
    for sig in signals:
        process.send_signal(sig)
        time.sleep(0.2)
    try:
        process.wait(timeout=30)
    finally:
        process.kill()
    return process.returncode, process.stderr.read(), time.monotonic() - start


HOST = """
use(drain={drain}, budget={budget})
rivetkit.Registry(endpoint="https://h.example").start()
print("after start", file=sys.stderr, flush=True)
"""


@pytest.mark.parametrize("sig", [signal.SIGINT, signal.SIGTERM])
def test_start_drains_then_ends_the_process_with_the_signal(sig):
    code, stderr, _ = run_host(HOST.format(drain=0.1, budget=60), [sig])
    assert code == -sig
    assert "drained" in stderr and "after start" not in stderr


def test_start_ends_after_the_grace_period_when_actors_do_not_stop():
    code, stderr, elapsed = run_host(HOST.format(drain="math.inf", budget=1.0), [signal.SIGTERM])
    assert code == -signal.SIGTERM
    assert "drained" not in stderr and "grace period" in stderr
    assert 1 <= elapsed < 10


@pytest.mark.parametrize("second", [signal.SIGINT, signal.SIGTERM])
def test_a_second_signal_ends_the_process_at_once(second):
    code, stderr, elapsed = run_host(
        HOST.format(drain="math.inf", budget=600), [signal.SIGINT, second]
    )
    assert code == -second
    assert "drained" not in stderr and elapsed < 10


def test_a_signal_after_shutdown_began_ends_the_process_at_once():
    code = """
    import threading
    use(drain=math.inf, budget=600)
    registry = rivetkit.Registry(endpoint="https://h.example")
    threading.Timer(0.1, registry.shutdown).start()
    registry.start()
    """
    status, _, elapsed = run_host(code, [signal.SIGTERM], delay=0.5)
    assert status == -signal.SIGTERM and elapsed < 10


@pytest.mark.parametrize("sig, status", [(signal.SIGINT, 130), (signal.SIGTERM, 143)])
def test_as_pid_1_start_exits_with_128_plus_the_signal(sig, status):
    code = """
    import os
    os.getpid = lambda: 1
    use(drain=0.1, budget=60)
    try:
        rivetkit.Registry(endpoint="https://h.example").start()
    finally:
        print("finally ran", file=sys.stderr, flush=True)
    """
    exit_status, stderr, _ = run_host(code, [sig])
    assert exit_status == status
    assert "drained" in stderr and "finally ran" in stderr


def test_as_pid_1_a_second_signal_exits_at_once_with_128_plus_it():
    code = """
    import os
    os.getpid = lambda: 1
    use(drain=math.inf, budget=600)
    rivetkit.Registry(endpoint="https://h.example").start()
    """
    status, _, elapsed = run_host(code, [signal.SIGTERM, signal.SIGINT])
    assert status == 130 and elapsed < 10


def test_a_signal_to_a_development_host_with_a_local_engine_waits_four_seconds():
    code = """
    use(drain=math.inf, budget=600)
    rivetkit.Registry().start()
    """
    status, _, elapsed = run_host(code, [signal.SIGINT])
    assert status == -signal.SIGINT
    assert 4 <= elapsed < 10
