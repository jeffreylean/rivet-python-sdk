"""The wire encodings a client speaks. Both carry the same values; only the bytes differ.

The shapes are core's: `registry/http.rs` for HTTP actions and errors in the Rivet checkout.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any

from .. import _codec
from ..errors import RivetError, received_error


@dataclass(frozen=True)
class Encoding:
    name: str
    """The value of `x-rivet-encoding`."""
    content_type: str
    dumps: Callable[[Any], bytes]
    """Raises `TypeError` for a value outside the value model of `_codec`."""
    loads: Callable[[bytes], Any]
    """Raises `ValueError` for bytes that are not one value."""

    def action_request(self, args: Sequence[Any]) -> bytes:
        return self.dumps({"args": list(args)})

    def action_output(self, body: bytes) -> Any:
        return _fields(self.loads(body), "output")[0]

    def error(self, body: bytes) -> RivetError:
        """The error an error response carries. Raises `ValueError` when it carries none."""
        return error_from(self.loads(body))


def error_from(value: Any) -> RivetError:
    """The error in an error body or an `Error` message. Raises `ValueError` when `value` is
    not one."""
    group, code, message = _fields(value, "group", "code", "message")
    if not all(isinstance(part, str) for part in (group, code, message)):
        raise ValueError(f"not a Rivet error: {value!r}")
    return received_error(group, code, message, value.get("metadata"))


def _fields(value: Any, *names: str) -> list[Any]:
    if not isinstance(value, dict) or any(name not in value for name in names):
        raise ValueError(f"expected an object with {', '.join(names)}, got {value!r}")
    return [value[name] for name in names]


def _json_dumps(value: Any) -> bytes:
    _codec.check(value)
    return json.dumps(value, separators=(",", ":")).encode()


CBOR = Encoding("cbor", "application/octet-stream", _codec.encode, _codec.decode)
JSON = Encoding("json", "application/json", _json_dumps, json.loads)
ENCODINGS = {encoding.name: encoding for encoding in (CBOR, JSON)}
