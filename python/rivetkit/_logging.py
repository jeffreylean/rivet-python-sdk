"""Log lines: `ctx.log`, the logfmt formatter, and the stderr handler `Registry.start()` sets up."""

from __future__ import annotations

import json
import logging
import os
import re
from collections.abc import Callable, Mapping, MutableMapping
from typing import TYPE_CHECKING, Any

LEVELS = {
    "trace": logging.DEBUG,
    "debug": logging.DEBUG,
    "info": logging.INFO,
    "warn": logging.WARNING,
    "error": logging.ERROR,
    "fatal": logging.CRITICAL,
    "silent": logging.CRITICAL + 1,
}
"""The `logging` level of each `RIVET_LOG_LEVEL` word."""

ACTOR_FIELDS = ("actor", "key", "actor_id")
"""The fields `ctx.log` adds to each record, written right after `level`."""

_RECORD_FIELDS = frozenset(vars(logging.makeLogRecord({}))) | {"message", "asctime"}
"""The attributes of every record. The others came through `extra`."""

_PLAIN = re.compile(r"[!#-<>-\[\]-~]+")
"""A value written without quotes: printable ASCII other than space, `"`, `=` and `\\`."""


if TYPE_CHECKING:
    _LoggerAdapter = logging.LoggerAdapter[logging.Logger]
else:
    # `LoggerAdapter` takes a type argument at run time from Python 3.11.
    _LoggerAdapter = logging.LoggerAdapter


class ActorLog(_LoggerAdapter):
    """`ctx.log`: adds the actor's fields to each record, then the fields `invocation()` gives
    for the invocation that makes the record. The caller's own `extra` wins over them."""

    def __init__(
        self,
        logger: logging.Logger,
        extra: Mapping[str, object],
        invocation: Callable[[], Mapping[str, object]],
    ) -> None:
        super().__init__(logger, extra)
        self._invocation = invocation

    def process(self, msg: Any, kwargs: MutableMapping[str, Any]) -> tuple[Any, Any]:
        # Before Python 3.13 the base class replaces the caller's `extra` with the adapter's.
        kwargs["extra"] = {
            **(self.extra or {}),
            **self._invocation(),
            **(kwargs.get("extra") or {}),
        }
        return msg, kwargs


class LogfmtFormatter(logging.Formatter):
    """One line per record: `level`, the actor fields the record has, `msg`, the other fields
    that came through `extra` in the order given, then `error` with the exception text. No
    timestamp."""

    def format(self, record: logging.LogRecord) -> str:
        fields = [f"level={record.levelname}"]
        fields += [
            f"{name}={_value(getattr(record, name))}"
            for name in ACTOR_FIELDS
            if hasattr(record, name)
        ]
        fields.append(f"msg={_quote(record.getMessage())}")
        fields += [
            f"{name}={_value(value)}"
            for name, value in vars(record).items()
            if name not in _RECORD_FIELDS and name not in ACTOR_FIELDS
        ]
        if record.exc_info and not record.exc_text:
            record.exc_text = self.formatException(record.exc_info)
        if record.exc_text:
            fields.append(f"error={_quote(record.exc_text)}")
        return " ".join(fields)


def configure() -> None:
    """Writes the records of the `rivetkit` logger to stderr as logfmt lines, at the level of
    `RIVET_LOG_LEVEL`. Does nothing when the root logger or the `rivetkit` logger already has
    a handler, so a program's own logging setup wins."""
    logger = logging.getLogger("rivetkit")
    if logging.getLogger().handlers or logger.handlers:
        return
    handler = logging.StreamHandler()
    handler.setFormatter(LogfmtFormatter())
    logger.addHandler(handler)
    word = os.environ.get("RIVET_LOG_LEVEL") or "warn"
    level = LEVELS.get(word.lower())
    logger.setLevel(LEVELS["warn"] if level is None else level)
    if level is None:
        logger.warning("RIVET_LOG_LEVEL %r is not a log level; logging at warn", word)


def _value(value: object) -> str:
    text = str(value)
    return text if _PLAIN.fullmatch(text) else _quote(text)


def _quote(text: str) -> str:
    return json.dumps(text, ensure_ascii=False)
