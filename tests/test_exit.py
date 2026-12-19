"""What happens to native calls when the process exits. Each case runs in a fresh process."""

from __future__ import annotations

from fresh_process import run


def test_a_call_still_being_delivered_when_the_process_exits_finishes_before_python_finalizes():
    # The loop's wake-up holds the delivering thread inside Python after the result is in, so
    # the main thread exits while the delivery is still running.
    code = """
import asyncio
import sys
import time

class SlowWake(asyncio.SelectorEventLoop):
    def call_soon_threadsafe(self, callback, *args, context=None):
        handle = super().call_soon_threadsafe(callback, *args, context=context)
        time.sleep(0.05)
        print("delivery finished", file=sys.stderr, flush=True)
        return handle

async def main():
    await rivetkit._native.shutdown_telemetry()

loop = SlowWake()
try:
    loop.run_until_complete(main())
finally:
    loop.close()
"""
    assert run(code) == "delivery finished\n"
