"""Action arguments and outputs: the JSON value model of the Rust SDK, CBOR-encoded.

A value is None, bool, int, float, str, a list or tuple of values, or a dict with str keys.
Integers must fit in i64 or u64 and floats must be finite, as in the Rust SDK.

Known gap: Rivet's tagged values (such as `["$BigInt", "..."]` and `["$Uint8Array", "..."]`)
are not translated. They decode as the plain lists they are on the wire.
"""

from __future__ import annotations

import math
from collections.abc import Sequence
from typing import Any

import cbor2

_INT_MIN = -(2**63)
_INT_MAX = 2**64 - 1


def encode(value: Any) -> bytes:
    """Encode `value`, or raise `TypeError` when it is outside the JSON value model."""
    check(value)
    return cbor2.dumps(value)


def encode_args(args: Sequence[Any]) -> bytes:
    """Positional arguments as one CBOR array, as the Rust SDK's `encode_varargs` sends event
    arguments."""
    return encode(list(args))


def decode(data: bytes) -> Any:
    """Raises `ValueError` for bytes that are not CBOR."""
    try:
        return cbor2.loads(data)
    except cbor2.CBORDecodeError as error:
        raise ValueError(f"invalid CBOR: {error}") from error


def decode_optional(data: bytes | None) -> Any:
    """`data` decoded, or None when there is none. Rivet sends CBOR null for an absent value,
    which decodes to None too."""
    return decode(data) if data else None


def decode_args(data: bytes) -> list[Any]:
    """Positional action arguments, as `decode_positional` reads them.

    Empty bytes and CBOR null mean no arguments; an array is the argument list; any other
    value is the single argument.
    """
    if not data:
        return []
    value = decode(data)
    if value is None:
        return []
    if isinstance(value, list):
        return value
    return [value]


def check(value: Any) -> None:
    """Raises `TypeError` when `value` is outside the JSON value model."""
    if value is None or isinstance(value, (bool, str)):
        return
    if isinstance(value, int):
        if not _INT_MIN <= value <= _INT_MAX:
            raise TypeError(f"integer {value} does not fit in i64 or u64")
        return
    if isinstance(value, float):
        if not math.isfinite(value):
            raise TypeError(f"float {value} is not finite")
        return
    if isinstance(value, (list, tuple)):
        for item in value:
            check(item)
        return
    if isinstance(value, dict):
        for key, item in value.items():
            if not isinstance(key, str):
                raise TypeError(f"dict key {key!r} is not a str")
            check(item)
        return
    raise TypeError(f"{type(value).__name__} is not a JSON-compatible value")
