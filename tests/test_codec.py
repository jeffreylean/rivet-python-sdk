"""The value model against the bytes the TypeScript SDK writes.

The expected bytes come from running the TypeScript SDK's own code under Node 24 with cbor-x
1.6.9, the version rivetkit 3.1.4 locks. `encodeJsonCompatValue`, `reviveJsonCompatValue` and
`jsonStringifyCompat` were cut unchanged from `src/common/encoding.ts`, and the script printed
`cbor.encode(encodeJsonCompatValue(value))`, which is `encodeCborCompat` in `src/serde.ts` and
what a TypeScript actor sends, and `jsonStringifyCompat(value)`, which is what a TypeScript
client sends as JSON. The CBOR a TypeScript client sends is `cbor.encode(value)` with no compat
step, printed the same way.
"""

from __future__ import annotations

import json
import math
import re
import time
from datetime import datetime, timedelta, timezone

import cbor2
import pytest

from rivetkit import _codec

AT_MS = datetime(2023, 11, 14, 22, 13, 20, 123000, tzinfo=timezone.utc)
AT_S = datetime(2023, 11, 14, 22, 13, 20, tzinfo=timezone.utc)


@pytest.mark.parametrize(
    ("value", "cbor"),
    [
        (b"\x01\x02\x03", "826b2455696e743841727261796441514944"),
        (2**64, "826724426967496e74743138343436373434303733373039353531363136"),
        (-(2**64), "826724426967496e74752d3138343436373434303733373039353531363136"),
        ({1}, "8264245365748101"),
        (["$USD", 5], "8265242455534405"),
        (["$$x", 1], "82642424247801"),
        (["$a", 1, 2], "836224610102"),
        ({1: "a"}, "d90103a1016161"),
        (AT_MS, "c1fb41d954fc4007df3b"),
        (AT_S, "c11a6553f100"),
        (2**40, "fb4270000000000000"),
        (-(2**32) - 1, "fbc1f0000000100000"),
        (2**32 - 1, "1affffffff"),
        (-(2**32), "3affffffff"),
    ],
    ids=repr,
)
def test_cbor_is_the_bytes_a_typescript_actor_sends(value, cbor):
    assert _codec.encode(value).hex() == cbor


@pytest.mark.parametrize(
    ("value", "text"),
    [
        (b"\x01\x02\x03", '["$Uint8Array","AQID"]'),
        (2**64, '["$BigInt","18446744073709551616"]'),
        (["$USD", 5], '["$$USD",5]'),
        (AT_MS, '"2023-11-14T22:13:20.123Z"'),
        (2**40, "1099511627776"),
        ({"a": [b"\xff"]}, '{"a":[["$Uint8Array","/w=="]]}'),
    ],
    ids=repr,
)
def test_json_is_the_text_a_typescript_client_sends(value, text):
    assert _codec.encode_json(value) == text.encode()


def test_json_writes_a_set_as_the_compat_layer_tags_it():
    # `jsonStringifyCompat` writes a Set as `{}` and loses it; `encodeJsonCompatValue`, which
    # every TypeScript peer revives, tags it.
    assert _codec.encode_json({1}) == b'["$Set",[1]]'


@pytest.mark.parametrize(
    ("cbor", "value"),
    [
        ("d840420102", b"\x01\x02"),
        ("420102", b"\x01\x02"),
        ("d90102820102", {1, 2}),
        ("d90103a1016161", {1: "a"}),
        ("f7", None),
        ("1b0000010000000000", 2**40),
        ("c249010000000000000000", 2**64),
        ("fb4270000000000000", 2**40),
        ("c1fb41d954fc4007df3b", AT_MS),
        ("c11a6553f100", AT_S),
    ],
)
def test_cbor_from_a_typescript_client_decodes_to_python_types(cbor, value):
    decoded = _codec.decode(bytes.fromhex(cbor))
    assert decoded == value
    assert type(decoded) is type(value)


@pytest.mark.parametrize(
    ("text", "value"),
    [
        ('["$Uint8Array","AQID"]', b"\x01\x02\x03"),
        ('["$ArrayBuffer","AQID"]', b"\x01\x02\x03"),
        ('["$BigInt","18446744073709551616"]', 2**64),
        ('["$Undefined",0]', None),
        ('{"a":["$Undefined",0]}', {"a": None}),
        ('["$Set",[1,["$BigInt","5"]]]', {1, 5}),
        ('["$Set",[[1,2]]]', {(1, 2)}),
        ('["$$USD",5]', ["$USD", 5]),
        ('["$$$x",1]', ["$$x", 1]),
        ('["$a",1,2]', ["$a", 1, 2]),
        ("1099511627776.0", 2**40),
    ],
)
def test_tagged_values_decode_from_json_and_cbor(text, value):
    assert _codec.decode_json(text.encode()) == value
    assert _codec.decode(cbor2.dumps(json.loads(text))) == value


ROUND_TRIPS = [
    None,
    True,
    0,
    -(2**31),
    2**40,
    -(2**53) + 1,
    2**53,
    -(2**70),
    1.5,
    2.0,
    "text",
    "$text",
    b"\x00\xff",
    [],
    [1, "two", [3.5, None]],
    ["$USD", 5],
    ["$$USD", 5],
    {"a": {"b": [1, 2]}, "$c": None},
    {1, "a"},
    {(1, 2), frozenset({3})},
    {"blob": b"x", "big": 2**64, "tags": {"a"}},
]


@pytest.mark.parametrize("value", ROUND_TRIPS, ids=repr)
def test_round_trip_in_cbor(value):
    decoded = _codec.decode(_codec.encode(value))
    assert decoded == value
    assert type(decoded) is type(value)


@pytest.mark.parametrize("value", ROUND_TRIPS, ids=repr)
def test_round_trip_in_json(value):
    decoded = _codec.decode_json(_codec.encode_json(value))
    assert decoded == value
    assert type(decoded) is type(value)


@pytest.mark.parametrize(
    ("value", "decoded"),
    [
        ((1, (2, 3)), [1, [2, 3]]),
        (bytearray(b"ab"), b"ab"),
        (memoryview(b"ab"), b"ab"),
        (frozenset({1}), {1}),
    ],
    ids=repr,
)
def test_other_containers_arrive_as_the_plain_type(value, decoded):
    for encode, decode in (
        (_codec.encode, _codec.decode),
        (_codec.encode_json, _codec.decode_json),
    ):
        assert decode(encode(value)) == decoded
        assert type(decode(encode(value))) is type(decoded)


def test_a_dict_with_keys_that_are_not_str_round_trips_in_cbor_as_a_map():
    value = {1: "a", (1, 2): b"z", None: {2**64: [{3}]}}
    assert _codec.decode(_codec.encode(value)) == value


def test_a_datetime_round_trips_in_cbor_and_arrives_in_utc():
    at = datetime(2023, 11, 14, 23, 13, 20, 123000, tzinfo=timezone(timedelta(hours=1)))
    decoded = _codec.decode(_codec.encode(at))
    assert decoded == at
    assert decoded.utcoffset() == timedelta(0)


def test_a_datetime_arrives_as_iso_text_over_json():
    assert _codec.decode_json(_codec.encode_json(AT_MS)) == "2023-11-14T22:13:20.123Z"


def test_nan_and_infinities_travel_in_cbor_and_become_null_in_json():
    assert math.isnan(_codec.decode(_codec.encode(math.nan)))
    assert _codec.decode(_codec.encode([math.inf, -math.inf])) == [math.inf, -math.inf]
    assert _codec.decode_json(_codec.encode_json([math.nan, math.inf])) == [None, None]


@pytest.mark.parametrize(
    ("value", "path"),
    [
        (object(), "root"),
        ([1, object()], "root[1]"),
        ({"a": {"b": [1, object()]}}, "a.b[1]"),
        ({object()}, "root.set[0]"),
        ({"at": datetime(2023, 1, 1)}, "at"),
        (1j, "root"),
    ],
    ids=repr,
)
def test_a_value_that_cannot_cross_raises_type_error_naming_its_path(value, path):
    for encode in (_codec.encode, _codec.encode_json, _codec.check):
        with pytest.raises(TypeError, match=f"at {re.escape(path)} "):
            encode(value)


def test_a_map_names_the_path_of_a_bad_key_or_value():
    with pytest.raises(TypeError, match=re.escape("at root.value(1) ")):
        _codec.encode({1: object()})
    with pytest.raises(TypeError, match=re.escape("at root.key(1j) ")):
        _codec.encode({1j: 1})


def test_a_dict_with_keys_that_are_not_str_cannot_cross_as_json():
    with pytest.raises(TypeError, match="at a "):
        _codec.encode_json({"a": {1: "x"}})


@pytest.mark.parametrize(
    "text",
    [
        '["$Nope",1]',
        '["$BigInt","x"]',
        '["$Uint8Array","not base64!"]',
        '["$Set",5]',
        '["$Set",[{"a":1}]]',
        "not json",
    ],
)
def test_json_that_is_not_a_value_raises_value_error(text):
    with pytest.raises(ValueError):
        _codec.decode_json(text.encode())


def test_bytes_that_are_not_cbor_raise_value_error():
    with pytest.raises(ValueError):
        _codec.decode(b"\x82\x01")


@pytest.mark.parametrize(
    ("value", "args"),
    [
        (None, []),
        ([], []),
        ([1, "a"], [1, "a"]),
        ("single", ["single"]),
        ({"k": 1}, [{"k": 1}]),
    ],
)
def test_decode_args_follows_decode_positional(value, args):
    assert _codec.decode_args(_codec.encode(value)) == args


def test_decode_args_of_empty_bytes_is_no_arguments():
    assert _codec.decode_args(b"") == []


def _shared(depth: int, pair) -> bytes:
    value: list = [0]
    for _ in range(depth):
        value = pair(value)
    return cbor2.dumps(value, value_sharing=True)


@pytest.mark.parametrize(
    "pair", [lambda v: [v, v], lambda v: ["$Set", [v, v]], lambda v: ["$$x", [v, v]]]
)
def test_shared_references_decode_in_time_linear_in_the_bytes(pair):
    data = _shared(60, pair)
    assert len(data) < 2000
    timer = time.perf_counter()
    _codec.decode(data)
    assert time.perf_counter() - timer < 0.5


def test_a_cyclic_value_decodes_to_a_cyclic_value():
    cyclic: list = []
    cyclic.append(cyclic)
    value = _codec.decode(cbor2.dumps(cyclic, value_sharing=True))
    assert value[0] is value


def test_a_set_that_holds_a_cycle_raises_value_error():
    cyclic: list = []
    cyclic.append(cyclic)
    with pytest.raises(ValueError, match="holds itself"):
        _codec.decode(cbor2.dumps(["$Set", [cyclic]], value_sharing=True))


def test_empty_containers_of_a_map_are_separate_lists():
    value = _codec.decode(cbor2.dumps(cbor2.CBORTag(259, {1: [], 2: []})))
    assert value == {1: [], 2: []}
    assert value[1] is not value[2]
