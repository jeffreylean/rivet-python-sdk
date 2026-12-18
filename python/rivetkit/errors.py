"""Errors that cross the boundary between an actor and its clients."""

from __future__ import annotations

import json
from typing import Any


class RivetError(Exception):
    """A structured error with a `group`, a `code`, a `message` and optional metadata.

    Errors raised by Rivet itself arrive as this type. Clients see the message and metadata
    only for public groups such as `user`; Rivet hides the rest behind `internal_error`.
    `metadata` must be JSON-serializable.
    """

    def __init__(self, group: str, code: str, message: str, *, metadata: Any = None) -> None:
        if metadata is not None:
            try:
                json.dumps(metadata, allow_nan=False)
            except (TypeError, ValueError) as exc:
                raise TypeError(f"error metadata must be JSON-serializable: {exc}") from None
        super().__init__(message)
        self.group = group
        self.code = code
        self.message = message
        self.metadata = metadata

    def __repr__(self) -> str:
        return f"{type(self).__name__}({self.group!r}, {self.code!r}, {self.message!r})"


class UserError(RivetError):
    """An error the client sees in full: HTTP 400 with group `user`, the code and the metadata."""

    def __init__(self, message: str, *, code: str = "user_error", metadata: Any = None) -> None:
        super().__init__("user", code, message, metadata=metadata)
