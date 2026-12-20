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

HOOK_EXCEPTION_TEXT = Row(
    "An exception in a connection hook reaches a connection's WebSocket with its text "
    "(`core/registry/websocket.rs:209`)"
)
UNDEFINED = Row(
    '`undefined` is written as `["$Undefined", 0]`, so an action that returns nothing answers '
    "`undefined` (`ts/common/encoding.ts:285`)"
)
WIDE_INTEGER = Row(
    "A whole number beyond 32 bits that a client sends as an integer reaches the actor as a "
    "`bigint`, which goes back as a `bigint` (`ts/serde.ts:54`)"
)
WHOLE_FLOAT = Row(
    "A float that holds a whole number, such as `3.0`, goes out as the integer `3`, since "
    "JavaScript has one `number` type (`ts/serde.ts:50`)"
)
CBOR_MAP_KEYS = Row(
    "A plain CBOR map with a key that is not a string arrives as an object with string keys "
    "(`ts/serde.ts:54`)"
)
EXTRA_ARGS = Row(
    "An action called with more arguments than it takes ignores the rest "
    "(`ts/registry/native.ts:5703`)"
)
MISSING_ARGS = Row(
    "An action called with fewer arguments than it takes gets `undefined` for the rest "
    "(`ts/registry/native.ts:5703`)"
)
CHUNKED = Row(
    "A response body always streams, chunked and without `content-length` "
    "(`ts/registry/native-http.ts:192`)"
)

FRAMING = {".headers.content-length": CHUNKED, ".headers.transfer-encoding": CHUNKED}
ARGUMENT_ERROR = (".body.code", ".body.group", ".body.message", ".status")

DOCUMENTED: dict[str, dict[str, Row]] = {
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
    "action:returns-nothing:json": {".body.output": UNDEFINED},
    "action:returns-nothing:cbor": {".body.output": UNDEFINED},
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
        for scenario in (
            "get",
            "post",
            "put-json",
            "params",
            "text",
            "json",
            "bytes",
            "status-and-headers",
        )
    },
    # Connections over the gateway's JSON protocol, and a plain WebSocket.
    "websocket:connection": {
        ".echo[1].output[6]": UNDEFINED,
        ".echo[1].output[7]": WIDE_INTEGER,
        ".echo[1].output[9]": WHOLE_FLOAT,
    },
    "websocket:connection-crash": {".first[1].message": HOOK_EXCEPTION_TEXT},
    "websocket:websocket-without-handler": {
        ".closed": NO_WEBSOCKET_HANDLER,
        ".open after 3 s": NO_WEBSOCKET_HANDLER,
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
    **{
        f"typescript-client:returns-nothing:{encoding}": {".returned": UNDEFINED}
        for encoding in ("json", "cbor", "bare")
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

# Findings: differences that no DIVERGENCE row records.

FINDINGS: dict[str, dict[str, Finding]] = {}

assert not DOCUMENTED.keys() & FINDINGS.keys()
EXPECTED: dict[str, Mapping[str, Row | Finding]] = {**DOCUMENTED, **FINDINGS}
