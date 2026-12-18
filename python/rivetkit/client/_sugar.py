"""Actions as attributes, for handles and connections."""

from __future__ import annotations

from typing import Any


class ActionAttributes:
    """`x.increment(5)` is `x.action("increment", 5)` for any name that does not start with
    `_`. An action named like a method, such as `connect`, is called with `action`."""

    def __getattr__(self, name: str) -> Any:
        if name.startswith("_"):
            raise AttributeError(name)
        action = self.action  # type: ignore[attr-defined]
        return lambda *args: action(name, *args)
