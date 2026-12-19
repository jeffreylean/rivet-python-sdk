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

_LEVEL_VARIABLES = ("RIVET_LOG_LEVEL", "LOG_LEVEL")
"""The variables that set the level when the code does not, first one first."""

_WORDS = {
    logging.DEBUG: "debug",
    logging.INFO: "info",
    logging.WARNING: "warn",
    logging.ERROR: "error",
    logging.CRITICAL: "fatal",
}
"""The word a line names each standard `logging` level by, Rivet's as in `LEVELS`."""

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
    """One line per record: `level`, `ts` and `target` when turned on, the actor fields the record
    has, `msg`, the other fields that came through `extra` in the order given, then `error` with
    the exception text. `ts` is the time in milliseconds since the epoch and `target` the
    logger's name, as in Rivet's TypeScript logger."""

    def __init__(self, *, timestamp: bool = False, target: bool = False) -> None:
        super().__init__()
        self._timestamp = timestamp
        self._target = target

    def format(self, record: logging.LogRecord) -> str:
        fields = [f"level={_value(_WORDS.get(record.levelno, record.levelname.lower()))}"]
        if self._timestamp:
            fields.append(f"ts={int(record.created * 1000)}")
        if self._target:
            fields.append(f"target={_value(record.name)}")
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


def configure(level: str | None = None) -> None:
    """Writes the records of the `rivetkit` logger to stderr as logfmt lines, at `level`, else
    the level of `RIVET_LOG_LEVEL`, else of `LOG_LEVEL`. `RIVET_LOG_TIMESTAMP=1` and
    `RIVET_LOG_TARGET=1` add `ts` and `target`. Does nothing when the root logger or the
    `rivetkit` logger already has a handler, so a program's own logging setup wins."""
    logger = logging.getLogger("rivetkit")
    if logging.getLogger().handlers or logger.handlers:
        return
    handler = logging.StreamHandler()
    handler.setFormatter(
        LogfmtFormatter(
            timestamp=os.environ.get("RIVET_LOG_TIMESTAMP") == "1",
            target=os.environ.get("RIVET_LOG_TARGET") == "1",
        )
    )
    logger.addHandler(handler)
    name, word = "log_level", level
    if word is None:
        name, word = next(
            ((name, os.environ[name]) for name in _LEVEL_VARIABLES if os.environ.get(name)),
            (name, "warn"),
        )
    found = LEVELS.get(word.lower())
    logger.setLevel(LEVELS["warn"] if found is None else found)
    if found is None:
        logger.warning("%s %r is not a log level; logging at warn", name, word)


def _value(value: object) -> str:
    text = str(value)
    return text if _PLAIN.fullmatch(text) else _quote(text)


def _quote(text: str) -> str:
    return json.dumps(text, ensure_ascii=False)
