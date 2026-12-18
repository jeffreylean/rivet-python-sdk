from __future__ import annotations

import math

import pytest

from rivetkit import _codec


@pytest.mark.parametrize(
    "value",
    [
        None,
        True,
        False,
        0,
        -(2**63),
        2**64 - 1,
        1.5,
        "text",
        [],
        [1, "two", [3.0, None]],
        {"a": {"b": [1, 2]}, "c": None},
    ],
)
def test_round_trip(value):
    assert _codec.decode(_codec.encode(value)) == value


def test_tuples_encode_as_lists():
    assert _codec.decode(_codec.encode((1, (2, 3)))) == [1, [2, 3]]


@pytest.mark.parametrize(
    "value",
    [
        math.nan,
        math.inf,
        -math.inf,
        [math.nan],
        2**64,
        -(2**63) - 1,
        {1: "int key"},
        {"nested": {(1,): 2}},
        b"bytes",
        {1, 2},
        object(),
        [object()],
    ],
)
def test_values_outside_the_json_model_are_rejected(value):
    with pytest.raises(TypeError):
        _codec.encode(value)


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
