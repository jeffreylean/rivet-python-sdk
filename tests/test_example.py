"""The example in examples/counter.py, driven through the fakes."""

from __future__ import annotations

import asyncio
import runpy
from pathlib import Path

import cbor2
import pytest
from fakes import FakeActionEvent, FakeStart, serve

from rivetkit import UserError

EXAMPLE = Path(__file__).parent.parent / "examples" / "counter.py"


@pytest.fixture(scope="module")
def counter():
    # Any run name but "__main__" defines and registers the actor without serving it.
    return runpy.run_path(str(EXAMPLE), run_name="example")["Counter"]


def test_the_counter_starts_from_its_create_input_and_counts_up(counter):
    async def main():
        first, second = FakeActionEvent("increment", 5), FakeActionEvent("increment")
        start = FakeStart(input=cbor2.dumps({"start": 10}))
        await serve(counter, first, second, start=start)
        return [await first.result(), await second.result()]

    assert asyncio.run(main()) == [15, 16]


def test_the_counter_refuses_an_amount_that_is_not_positive(counter):
    async def main():
        event = FakeActionEvent("increment", 0)
        await serve(counter, event)
        return await event.result()

    with pytest.raises(UserError) as raised:
        asyncio.run(main())
    assert (raised.value.code, raised.value.metadata) == ("bad_amount", {"amount": 0})
