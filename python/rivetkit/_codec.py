"""The values that action arguments and outputs, events, connection params and create input
carry, and their bytes, as the TypeScript SDK's `common/encoding.ts` defines them.

| TypeScript                  | Python                                                  |
| --------------------------- | ------------------------------------------------------- |
| `null`, `undefined`         | `None`                                                  |
| `boolean`                   | `bool`                                                  |
| `number`, `bigint`          | `int`, `float`                                          |
| `string`                    | `str`                                                   |
| `Uint8Array`, `ArrayBuffer` | `bytes`; `bytearray` and `memoryview` send as `bytes`   |
| `Array`                     | `list`; a `tuple` sends as a list                       |
| `Set`                       | `set`; a `frozenset` sends as a set                     |
| plain object                | `dict` with `str` keys                                  |
| `Map`                       | `dict` with a key that is not a `str`                   |
| `Date`                      | `datetime` with a timezone; it arrives in UTC           |

Inside a set item or a map key, which Python must hash, a list arrives as a tuple and a set as
a frozenset.

An `int` in JavaScript's safe range, up to 2**53 - 1 either way, sends as a `number`, and any
other `int` as a `bigint`, so a TypeScript peer never loses digits. A `bigint` arrives as an
`int`. cbor-x writes a `number` beyond 32 bits as a float, so a float that holds a whole number
beyond 32 bits but in the safe range arrives as an `int`. Other floats, NaN and the infinities
included, stay floats.

On the wire, CBOR and JSON alike, a value JSON cannot hold travels as a two-item array tagged
with a `$` name, as `encodeCborCompat` writes it: `["$Uint8Array", "<base64>"]`,
`["$BigInt", "<decimal>"]` and `["$Set", [...]]`. A two-item list whose first item is a `str`
starting with `$` gains one more `$`, so `["$USD", 5]` round-trips. Decoding also reads
`["$ArrayBuffer", ...]`, `["$Undefined", 0]`, and the CBOR that the TypeScript client writes
with cbor-x: byte strings, tag 64 byte arrays, tag 258 sets, tag 259 maps, bignums,
`undefined` and tag 1 dates.

JSON carries less than CBOR, as in the TypeScript SDK. A `datetime` sends as the ISO text that
`Date.toJSON` writes, and arrives as that `str`. NaN and the infinities send as `null`. A `dict`
with a key that is not a `str` cannot send as JSON. Core turns a `Map` an actor returns into
`{}` for a JSON client.

A value that cannot cross the wire raises `TypeError` that names its path, as
`assertJsonCompatValue` does: `root`, `root[0]`, `a.b`, `root.set[0]`, `root.key(k)`. Values
that cbor-x tags and Python has no type for, such as other typed arrays, `RegExp` and `Error`,
arrive as `cbor2.CBORTag` and cannot be sent.
"""

from __future__ import annotations

import base64
import json
import math
from collections.abc import Iterable, Mapping, Sequence
from datetime import datetime, timezone
from typing import Any

import cbor2

_MAX_SAFE_INTEGER = 2**53 - 1
_UINT32_END = 2**32
"""cbor-x writes a `number` as a CBOR integer when its magnitude fits in 32 bits, and as a
float otherwise."""

_TAG_DATE_EPOCH = 1
_TAG_UINT8_ARRAY = 64
_TAG_MAP = 259

_BIGINT = "$BigInt"
_UINT8_ARRAY = "$Uint8Array"
_ARRAY_BUFFER = "$ArrayBuffer"
_UNDEFINED = "$Undefined"
_SET = "$Set"


def encode(value: Any) -> bytes:
    """`value` as CBOR. Raises `TypeError` when it cannot cross the wire."""
    return cbor2.dumps(_to_wire(value, "", as_json=False))


def encode_json(value: Any) -> bytes:
    """`value` as JSON. Raises `TypeError` when it cannot cross the wire as JSON."""
    return json.dumps(_to_wire(value, "", as_json=True), separators=(",", ":")).encode()


def encode_args(args: Sequence[Any]) -> bytes:
    """Positional arguments as one CBOR array, as the Rust SDK's `encode_varargs` sends event
    arguments."""
    return encode(list(args))


def check(value: Any) -> None:
    """Raises `TypeError` when `value` cannot cross the wire as CBOR."""
    _to_wire(value, "", as_json=False)


def decode(data: bytes) -> Any:
    """Raises `ValueError` for bytes that are not one CBOR value."""
    try:
        value = cbor2.loads(data, tag_hook=_cbor_tag)
    except cbor2.CBORDecodeError as error:
        raise ValueError(f"invalid CBOR: {error}") from error
    return _revived(value)


def decode_json(data: bytes) -> Any:
    """Raises `ValueError` for bytes that are not one JSON value."""
    return _revived(json.loads(data))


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


def _to_wire(value: Any, path: str, *, as_json: bool) -> Any:
    """`value` as the tree that cbor2 or `json` writes, shaped as `encodeJsonCompatValue`
    shapes it."""
    if value is None or isinstance(value, (bool, str)):
        return value
    if isinstance(value, int):
        if abs(value) > _MAX_SAFE_INTEGER:
            return [_BIGINT, str(value)]
        if as_json or -_UINT32_END <= value < _UINT32_END:
            return value
        return float(value)
    if isinstance(value, float):
        # `JSON.stringify` writes NaN and the infinities as null.
        return None if as_json and not math.isfinite(value) else value
    if isinstance(value, (bytes, bytearray, memoryview)):
        return [_UINT8_ARRAY, base64.b64encode(value).decode()]
    where = path or "root"
    if isinstance(value, datetime):
        return _date(value, where, as_json=as_json)
    if isinstance(value, (set, frozenset)):
        items = enumerate(value)
        return [_SET, [_to_wire(item, f"{where}.set[{i}]", as_json=as_json) for i, item in items]]
    if isinstance(value, (list, tuple)):
        array = [_to_wire(item, f"{where}[{i}]", as_json=as_json) for i, item in enumerate(value)]
        if len(array) == 2 and isinstance(array[0], str) and array[0].startswith("$"):
            array[0] = "$" + array[0]
        return array
    if isinstance(value, dict):
        if all(isinstance(key, str) for key in value):
            return {
                key: _to_wire(item, f"{path}.{key}" if path else key, as_json=as_json)
                for key, item in value.items()
            }
        if as_json:
            raise TypeError(
                f"value at {where} is a dict with keys that are not str, which JSON cannot hold"
            )
        entries = {
            _frozen(_to_wire(key, f"{where}.key({key})", as_json=False)): _to_wire(
                item, f"{where}.value({key})", as_json=False
            )
            for key, item in value.items()
        }
        return cbor2.CBORTag(_TAG_MAP, entries)
    raise TypeError(f'value at {where} of type "{type(value).__name__}" cannot cross the wire')


def _date(value: datetime, where: str, *, as_json: bool) -> Any:
    """`value` as cbor-x writes a `Date`, or as `Date.toJSON` writes it for JSON."""
    if value.utcoffset() is None:
        raise TypeError(f"value at {where} is a datetime without a timezone")
    if as_json:
        iso = value.astimezone(timezone.utc).isoformat(timespec="milliseconds")
        return iso.removesuffix("+00:00") + "Z"
    seconds = value.timestamp()
    if value.microsecond == 0 and 0 <= seconds < _UINT32_END:
        return cbor2.CBORTag(_TAG_DATE_EPOCH, int(seconds))
    return cbor2.CBORTag(_TAG_DATE_EPOCH, seconds)


def _frozen(value: Any) -> Any:
    """`value` with its lists as tuples and its sets as frozensets, so that it can be a dict
    key or a set item."""
    if isinstance(value, list):
        return tuple(_frozen(item) for item in value)
    if isinstance(value, set):
        return frozenset(value)
    return value


def _cbor_tag(tag: cbor2.CBORTag, _immutable: bool) -> Any:
    """The value of a CBOR tag that cbor-x writes and cbor2 does not decode itself. cbor2
    decodes the content of a tag with tuples and frozen dicts, which `_revive` thaws."""
    if tag.tag == _TAG_MAP or tag.tag == _TAG_UINT8_ARRAY and isinstance(tag.value, bytes):
        return tag.value
    return tag


def _revived(value: Any) -> Any:
    """`_revive(value)`. Raises `ValueError` for a set item or map key that Python cannot hash,
    such as a map."""
    try:
        return _revive(value)
    except TypeError as error:
        raise ValueError(f"a set item or map key is not hashable: {error}") from error


def _revive(value: Any) -> Any:
    """`value` with its tagged arrays turned back into values, as `reviveJsonCompatValue`
    does."""
    if isinstance(value, float):
        if value.is_integer() and _UINT32_END <= abs(value) <= _MAX_SAFE_INTEGER:
            return int(value)
        return value
    if isinstance(value, (list, tuple)):
        if len(value) == 2 and isinstance(value[0], str) and value[0].startswith("$"):
            return _tagged(value[0], value[1])
        return [_revive(item) for item in value]
    if isinstance(value, Mapping):
        return {_frozen(_revive(key)): _revive(item) for key, item in value.items()}
    if isinstance(value, (set, frozenset)):
        return _set(_revive(item) for item in value)
    if value is cbor2.undefined:
        return None
    return value


def _tagged(name: str, payload: Any) -> Any:
    """The value of the tagged array `[name, payload]`. Raises `ValueError` for a tag
    `reviveJsonCompatValue` does not know, as it throws."""
    try:
        if name == _BIGINT:
            return int(payload)
        if name in (_UINT8_ARRAY, _ARRAY_BUFFER):
            return base64.b64decode(payload, validate=True)
        if name == _UNDEFINED:
            return None
        if name == _SET:
            if not isinstance(payload, (list, tuple)):
                raise TypeError(f"its items are a {type(payload).__name__}, not a list")
            return _set(_revive(item) for item in payload)
    except (TypeError, ValueError) as error:
        raise ValueError(f"malformed {name} value: {error}") from error
    if name.startswith("$$"):
        return [name[1:], _revive(payload)]
    raise ValueError(f"unknown tagged value {name!r}")


def _set(items: Iterable[Any]) -> set[Any]:
    """A set of `items`, frozen as `_frozen` freezes them."""
    return {_frozen(item) for item in items}
