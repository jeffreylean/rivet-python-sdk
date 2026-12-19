"""The wire encodings a client speaks. Both carry the same values; only the bytes differ.

The shapes are core's, in Rivet's repository: `registry/http.rs` for HTTP actions and errors,
and `registry/actor_connect.rs` for the messages of a connection.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any

from .. import _codec
from ..errors import ActorSpecifier, RivetError, received_error
from ._transport import Frame


@dataclass(frozen=True)
class Init:
    """The connection is open."""

    actor_id: str
    connection_id: str


@dataclass(frozen=True)
class ActionResponse:
    id: int
    output: Any


@dataclass(frozen=True)
class Event:
    name: str
    args: list[Any]


@dataclass(frozen=True)
class ErrorMessage:
    """The error of the action `action_id`, or of the connection when that is None."""

    error: RivetError
    action_id: int | None


Message = Init | ActionResponse | Event | ErrorMessage
"""A message the actor sends over a connection."""


@dataclass(frozen=True)
class Encoding:
    name: str
    """The value of `x-rivet-encoding`."""
    content_type: str
    dumps: Callable[[Any], bytes]
    """Raises `TypeError` for a value outside the value model of `_codec`."""
    loads: Callable[[bytes], Any]
    """Raises `ValueError` for bytes that are not one value."""
    text: bool
    """Whether connection messages travel as text frames."""

    def action_request(self, args: Sequence[Any]) -> bytes:
        return self.dumps({"args": list(args)})

    def action_output(self, body: bytes) -> Any:
        return _fields(self.loads(body), "output")[0]

    def error(self, body: bytes, *, status_code: int, ray_id: str | None) -> RivetError:
        """The error an error response carries. Raises `ValueError` when it carries none."""
        return error_from(self.loads(body), status_code=status_code, ray_id=ray_id)

    def action_message(self, action_id: int, name: str, args: Sequence[Any]) -> Frame:
        val = {"id": action_id, "name": name, "args": list(args)}
        return self._frame({"body": {"tag": "ActionRequest", "val": val}})

    def subscription_message(self, event: str, subscribe: bool) -> Frame:
        val = {"eventName": event, "subscribe": subscribe}
        return self._frame({"body": {"tag": "SubscriptionRequest", "val": val}})

    def message(self, frame: Frame) -> Message:
        """The message in `frame`. Raises `ValueError` when it holds none."""
        value = self.loads(frame.encode() if isinstance(frame, str) else frame)
        (body,) = _fields(value, "body")
        tag, val = _fields(body, "tag", "val")
        if tag == "Init":
            return Init(*_fields(val, "actorId", "connectionId"))
        if tag == "ActionResponse":
            action_id, output = _fields(val, "id", "output")
            return ActionResponse(_action_id(action_id), output)
        if tag == "Event":
            name, args = _fields(val, "name", "args")
            # Core sends the arguments as one array; anything else is a single argument.
            return Event(name, args if isinstance(args, list) else [args])
        if tag == "Error":
            error = error_from(val)
            action_id = val.get("actionId")
            return ErrorMessage(error, None if action_id is None else _action_id(action_id))
        raise ValueError(f"unknown message tag {tag!r}")

    def _frame(self, value: Any) -> Frame:
        data = self.dumps(value)
        return data.decode() if self.text else data


def error_from(
    value: Any, *, status_code: int | None = None, ray_id: str | None = None
) -> RivetError:
    """The error in an error body or an `Error` message. Raises `ValueError` when `value` is
    not one."""
    group, code, message = _fields(value, "group", "code", "message")
    if not all(isinstance(part, str) for part in (group, code, message)):
        raise ValueError(f"not a Rivet error: {value!r}")
    try:
        return received_error(
            group,
            code,
            message,
            value.get("metadata"),
            status_code=status_code,
            ray_id=ray_id,
            actor=_actor(value.get("actor")),
        )
    except TypeError as error:
        raise ValueError(f"not a Rivet error: {error}") from error


def _actor(value: Any) -> ActorSpecifier | None:
    """The `actor` of an error, which core adds when it knows the actor. An unreadable one is
    left out rather than hiding the error itself."""
    if not isinstance(value, dict):
        return None
    actor_id, generation, key = value.get("actorId"), value.get("generation"), value.get("key")
    if not isinstance(actor_id, str) or type(generation) is not int:
        return None
    return ActorSpecifier(actor_id, generation, key if isinstance(key, str) else None)


def _action_id(value: Any) -> int:
    """An action ID. Core writes it in JSON as `["$BigInt", "7"]`, which decodes to an int."""
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"not an action ID: {value!r}")
    return value


def _fields(value: Any, *names: str) -> list[Any]:
    if not isinstance(value, dict) or any(name not in value for name in names):
        raise ValueError(f"expected an object with {', '.join(names)}, got {value!r}")
    return [value[name] for name in names]


CBOR = Encoding("cbor", "application/octet-stream", _codec.encode, _codec.decode, text=False)
JSON = Encoding("json", "application/json", _codec.encode_json, _codec.decode_json, text=True)
ENCODINGS = {encoding.name: encoding for encoding in (CBOR, JSON)}
