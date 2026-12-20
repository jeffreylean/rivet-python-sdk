"""Where the TypeScript twin and the Python twin are expected to differ, by scenario.

Each scenario maps the paths where the twins differ, as `differential.differences` names them,
to the reason. A scenario not listed must show no difference, and a listed one must differ at
exactly its paths, so an entry fails once its difference is gone or has moved.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass


@dataclass(frozen=True)
class Row:
    """A difference that docs/parity.md records: the TypeScript-column text of its DIVERGENCE
    row, as the doc has it."""

    typescript: str


@dataclass(frozen=True)
class Finding:
    """A difference that no DIVERGENCE row of docs/parity.md records."""

    note: str


# Documented differences.

NO_WEBSOCKET_HANDLER = Row(
    "Without `onWebSocket`, the socket opens and nothing answers it "
    "(`napi/napi_actor_events.rs:647`)"
)

DOCUMENTED: dict[str, dict[str, Row]] = {
    "websocket:websocket-without-handler": {
        ".closed": NO_WEBSOCKET_HANDLER,
        ".open after 3 s": NO_WEBSOCKET_HANDLER,
    },
}

# Findings: differences that no DIVERGENCE row records.

INTERNAL_ERROR_GROUP = Finding(
    "An exception that is not a RivetError reaches the client as `rivetkit.internal_error` from "
    "the TypeScript actor and as `core.internal_error` from the Python actor. The PARITY row "
    "'Any other error reaches the client as `internal_error`' checks the code alone."
)
UNDEFINED = Finding(
    "A TypeScript action that returns nothing, or echoes an `undefined` it was sent, answers "
    '`["$Undefined", 0]`; Python has no `undefined`, so its actor answers `null`. A TypeScript '
    "client gets `null` in place of `undefined` from a Python actor, against the PARITY row on "
    "values beyond JSON."
)
WIDE_INTEGER = Finding(
    "A whole number beyond 32 bits that a client sends as an integer reaches a TypeScript actor "
    'as a `bigint`, which it sends back as `["$BigInt", ...]`, and a Python actor as an `int`, '
    "which it sends back as a float, as cbor-x writes a `number`. A TypeScript client gets a "
    "`bigint` from one twin and a `number` from the other."
)
WHOLE_FLOAT = Finding(
    "A float that holds a whole number, such as `3.0`, comes back from a TypeScript actor as the "
    "integer `3`, since JavaScript has one `number` type, and from a Python actor as `3.0`. A "
    "Python client gets an `int` from one twin and a `float` from the other."
)
CBOR_MAP_KEYS = Finding(
    "A plain CBOR map with a key that is not a string, as a non-JavaScript client writes it, "
    'reaches a TypeScript actor as an object whose key is the string `"1"`, and a Python actor '
    "as a `dict` with the key `1`, which it sends back as a tag 259 map."
)
EXTRA_ARGS = Finding(
    "An action called with more arguments than it takes ignores the rest in TypeScript, and "
    "fails with HTTP 500 `core.internal_error` in Python, whose call raises `TypeError`."
)
MISSING_ARGS = Finding(
    "An action called with fewer arguments than it takes runs with `undefined` for the rest in "
    "TypeScript, and fails with HTTP 500 `core.internal_error` in Python, whose call raises "
    "`TypeError`."
)
CHUNKED = Finding(
    "A plain response with a whole body comes from a TypeScript actor with "
    "`transfer-encoding: chunked` and no `content-length`, and from a Python actor with its "
    "`content-length`."
)
TEXT_TYPE = Finding(
    "A plain response with a text body and no content type gets `text/plain;charset=UTF-8` from "
    "TypeScript's web `Response` and `text/plain; charset=utf-8` from `rivetkit.Response`."
)

FRAMING = {".headers.content-length": CHUNKED, ".headers.transfer-encoding": CHUNKED}
ARGUMENT_ERROR = (".body.code", ".body.group", ".body.message", ".status")

FINDINGS: dict[str, dict[str, Finding]] = {
    # Actions at the wire.
    "action:echo-values:json": {
        ".body.output[6]": UNDEFINED,
        ".body.output[7]": WIDE_INTEGER,
        ".body.output[9]": WHOLE_FLOAT,
    },
    "action:echo-values:cbor": {
        ".body.output[5]": CBOR_MAP_KEYS,
        ".body.output[10]": UNDEFINED,
        ".body.output[11]": WIDE_INTEGER,
        ".body.output[13]": WHOLE_FLOAT,
    },
    "action:echo-unknown-tag:json": {".body.group": INTERNAL_ERROR_GROUP},
    "action:echo-unknown-tag:cbor": {".body.group": INTERNAL_ERROR_GROUP},
    "action:returns-nothing:json": {".body.output": UNDEFINED},
    "action:returns-nothing:cbor": {".body.output": UNDEFINED},
    "action:internal-error:json": {".body.group": INTERNAL_ERROR_GROUP},
    "action:internal-error:cbor": {".body.group": INTERNAL_ERROR_GROUP},
    **{
        f"action:extra-args:{encoding}": dict.fromkeys(
            (*ARGUMENT_ERROR, ".body.actor", ".body.output"), EXTRA_ARGS
        )
        for encoding in ("json", "cbor")
    },
    **{
        f"action:missing-args:{encoding}": dict.fromkeys(
            (*ARGUMENT_ERROR, ".body.metadata"), MISSING_ARGS
        )
        for encoding in ("json", "cbor")
    },
    # Plain requests.
    **{
        f"request:{scenario}": FRAMING
        for scenario in ("get", "post", "put-json", "params", "json", "bytes", "status-and-headers")
    },
    "request:text": {**FRAMING, ".headers.content-type": TEXT_TYPE},
    "request:crash": {
        ".body.group": INTERNAL_ERROR_GROUP,
        ".headers.content-length": INTERNAL_ERROR_GROUP,
    },
    # A connection over the gateway's JSON protocol.
    "websocket:connection": {
        ".echo[1].output[6]": UNDEFINED,
        ".echo[1].output[7]": WIDE_INTEGER,
        ".echo[1].output[9]": WHOLE_FLOAT,
        ".explode[1].group": INTERNAL_ERROR_GROUP,
    },
    # The Python client.
    **{
        f"python-client:{scenario}:{encoding}": paths
        for encoding in ("json", "cbor")
        for scenario, paths in {
            "values": {".returned[7].float": WHOLE_FLOAT, ".returned[7].int": WHOLE_FLOAT},
            "connection": {
                ".returned.dict[0][1][7].float": WHOLE_FLOAT,
                ".returned.dict[0][1][7].int": WHOLE_FLOAT,
            },
            "internal-error": {".raised.group": INTERNAL_ERROR_GROUP},
        }.items()
    },
    # The TypeScript client.
    "typescript-client:values:json": {
        ".returned[5].bigint": WIDE_INTEGER,
        ".returned[5].number": WIDE_INTEGER,
    },
    "typescript-client:connection:json": {
        ".returned.object[0][1][5].bigint": WIDE_INTEGER,
        ".returned.object[0][1][5].number": WIDE_INTEGER,
    },
    # In CBOR the TypeScript client does not escape `["$USD", 5]`, so both twins fail to read it.
    "typescript-client:dollar-array:cbor": {".raised.group": INTERNAL_ERROR_GROUP},
    **{
        f"typescript-client:{scenario}:{encoding}": paths
        for encoding in ("json", "cbor", "bare")
        for scenario, paths in {
            "returns-nothing": {".returned": UNDEFINED},
            "internal-error": {".raised.group": INTERNAL_ERROR_GROUP},
        }.items()
    },
    **{
        f"typescript-client:{scenario}:{encoding}": paths
        for encoding in ("cbor", "bare")
        for scenario, paths in {
            "values": {".returned[10]": UNDEFINED},
            "connection": {".returned.object[0][1][10]": UNDEFINED},
        }.items()
    },
}

assert not DOCUMENTED.keys() & FINDINGS.keys()
EXPECTED: dict[str, Mapping[str, Row | Finding]] = {**DOCUMENTED, **FINDINGS}
