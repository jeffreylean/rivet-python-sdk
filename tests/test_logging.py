"""Log lines: `ctx.log`, the logfmt formatter, the handler `Registry.start()` sets up before it
serves, and the trace export it flushes after."""

from __future__ import annotations

import contextlib
import json
import logging
import types

import pytest
from fakes import FakeContext, FakeNativeRegistry

from rivetkit import ActorContext, Registry
from rivetkit._logging import LogfmtFormatter, configure


def formatted(msg, *args, level=logging.INFO, extra=None, exc_info=None):
    """The line `LogfmtFormatter` writes for a record logged with these arguments."""
    record = logging.getLogger("rivetkit.test").makeRecord(
        "rivetkit.test", level, __file__, 1, msg, args, exc_info, extra=extra
    )
    return LogfmtFormatter().format(record)


def test_a_plain_message_is_its_level_and_quoted_msg():
    assert formatted("user %s connected", "ada") == 'level=info msg="user ada connected"'


def test_the_actor_fields_come_first_in_a_fixed_order():
    extra = {"actor_id": "44096d46", "key": "lobby", "actor": "room"}
    assert (
        formatted("hi", extra=extra) == 'level=info actor=room key=lobby actor_id=44096d46 msg="hi"'
    )


def test_extra_fields_follow_msg_in_the_order_given():
    extra = {"user_id": 123, "plan": "pro", "actor": "room"}
    assert formatted("hi", extra=extra, level=logging.WARNING) == (
        'level=warn actor=room msg="hi" user_id=123 plan=pro'
    )


@pytest.mark.parametrize(
    "value, written",
    [
        ("Ada Lovelace", '"Ada Lovelace"'),
        ("a=b", '"a=b"'),
        ('say "hi"', '"say \\"hi\\""'),
        ("back\\slash", '"back\\\\slash"'),
        ("two\nlines", '"two\\nlines"'),
        ("", '""'),
        ("café", '"café"'),
        ({"a": 1}, "\"{'a': 1}\""),
        ("/rooms/1?x=1", '"/rooms/1?x=1"'),
        ("/rooms/1", "/rooms/1"),
        (1.5, "1.5"),
        (None, "None"),
    ],
)
def test_only_a_value_that_is_not_a_plain_token_is_quoted(value, written):
    assert formatted("m", extra={"field": value}) == f'level=info msg="m" field={written}'


def test_an_exception_is_the_quoted_traceback_on_the_same_line():
    with pytest.raises(ZeroDivisionError) as raised:
        1 / 0
    exc_info = (raised.type, raised.value, raised.tb)
    line = formatted("failed", level=logging.ERROR, extra={"step": 2}, exc_info=exc_info)
    head, error = line.split(" error=", 1)
    assert head == 'level=error msg="failed" step=2'
    assert "\n" not in line
    traceback = json.loads(error)
    assert traceback.startswith("Traceback (most recent call last):\n")
    assert traceback.endswith("ZeroDivisionError: division by zero")


def actor_log(**identity):
    return ActorContext(FakeContext(**identity)).log


@pytest.mark.parametrize(
    "level, word",
    [
        (logging.DEBUG, "debug"),
        (logging.INFO, "info"),
        (logging.WARNING, "warn"),
        (logging.ERROR, "error"),
        (logging.CRITICAL, "fatal"),
        # A level `logging` has no name for.
        (25, '"level 25"'),
    ],
)
def test_the_level_is_rivets_word_for_it(level, word):
    assert formatted("m", level=level) == f'level={word} msg="m"'


def test_ts_and_target_follow_the_level_when_turned_on():
    record = logging.getLogger("rivetkit.test").makeRecord(
        "rivetkit.test", logging.INFO, __file__, 1, "hi", (), None, extra={"actor": "room"}
    )
    record.created = 1_700_000_000.1234
    line = LogfmtFormatter(timestamp=True, target=True).format(record)
    assert line == 'level=info ts=1700000000123 target=rivetkit.test actor=room msg="hi"'


def test_ctx_log_adds_the_actor_name_key_and_id_to_each_record(caplog):
    log = actor_log(name="room", key=("lobby",), actor_id="a1")
    with caplog.at_level(logging.INFO, logger="rivetkit.actor"):
        log.info("user connected")
        log.warning("again")
    assert [(r.name, r.actor, r.key, r.actor_id) for r in caplog.records] == [
        ("rivetkit.actor", "room", "lobby", "a1"),
        ("rivetkit.actor", "room", "lobby", "a1"),
    ]


def test_ctx_log_merges_the_callers_extra_and_the_caller_wins(caplog):
    log = actor_log(name="room", key=("lobby",), actor_id="a1")
    with caplog.at_level(logging.INFO, logger="rivetkit.actor"):
        log.info("user connected", extra={"user_id": 123, "key": "mine"})
    [record] = caplog.records
    assert (record.actor, record.key, record.actor_id, record.user_id) == (
        "room",
        "mine",
        "a1",
        123,
    )


def test_ctx_log_joins_a_key_of_several_parts_with_slashes(caplog):
    log = actor_log(key=("eu", "lobby", "7"))
    with caplog.at_level(logging.INFO, logger="rivetkit.actor"):
        log.info("hi")
    assert caplog.records[0].key == "eu/lobby/7"


@pytest.fixture(autouse=True)
def no_log_variables(monkeypatch):
    for name in ("RIVET_LOG_LEVEL", "LOG_LEVEL", "RIVET_LOG_TIMESTAMP", "RIVET_LOG_TARGET"):
        monkeypatch.delenv(name, raising=False)


@contextlib.contextmanager
def unconfigured():
    """A program that set up no logging: no handler on the root logger or on `rivetkit`. Yields
    the `rivetkit` logger, and restores both loggers when the block ends. pytest adds handlers
    to the root logger around each test phase, so use it inside the test."""
    root, logger = logging.getLogger(), logging.getLogger("rivetkit")
    saved = root.handlers[:], logger.handlers[:], logger.level
    root.handlers.clear()
    logger.handlers.clear()
    try:
        yield logger
    finally:
        root.handlers[:], logger.handlers[:] = saved[:2]
        logger.setLevel(saved[2])


def test_configure_writes_logfmt_lines_to_stderr_at_warn_once(capsys):
    with unconfigured() as logger:
        configure()
        configure()
        handlers = len(logger.handlers)
        log = logging.getLogger("rivetkit.actor")
        log.info("hidden")
        log.warning("shown", extra={"actor": "room", "n": 1})
    assert handlers == 1
    assert capsys.readouterr().err == 'level=warn actor=room msg="shown" n=1\n'


def test_configure_does_nothing_when_the_root_logger_has_a_handler():
    with unconfigured() as logger:
        logging.getLogger().addHandler(logging.NullHandler())
        configure()
        assert (logger.handlers, logger.level) == ([], logging.NOTSET)


def test_configure_does_nothing_when_rivetkit_has_a_handler():
    with unconfigured() as logger:
        own = logging.NullHandler()
        logger.addHandler(own)
        configure()
        assert (logger.handlers, logger.level) == ([own], logging.NOTSET)


@pytest.mark.parametrize(
    "word, level",
    [
        ("trace", logging.DEBUG),
        ("debug", logging.DEBUG),
        ("info", logging.INFO),
        ("INFO", logging.INFO),
        ("warn", logging.WARNING),
        ("error", logging.ERROR),
        ("fatal", logging.CRITICAL),
        ("silent", logging.CRITICAL + 1),
        ("", logging.WARNING),
    ],
)
def test_configure_sets_the_level_of_rivet_log_level(monkeypatch, capsys, word, level):
    monkeypatch.setenv("RIVET_LOG_LEVEL", word)
    with unconfigured() as logger:
        configure()
        assert logger.level == level
    assert capsys.readouterr().err == ""


def test_configure_logs_at_warn_and_names_an_unknown_level(monkeypatch, capsys):
    monkeypatch.setenv("RIVET_LOG_LEVEL", "verbose")
    with unconfigured() as logger:
        configure()
        assert logger.level == logging.WARNING
    assert capsys.readouterr().err == (
        "level=warn msg=\"RIVET_LOG_LEVEL 'verbose' is not a log level; logging at warn\"\n"
    )


@pytest.mark.parametrize(
    "variables, level",
    [
        ({"LOG_LEVEL": "error"}, logging.ERROR),
        ({"RIVET_LOG_LEVEL": "info", "LOG_LEVEL": "error"}, logging.INFO),
        ({"RIVET_LOG_LEVEL": "", "LOG_LEVEL": "error"}, logging.ERROR),
    ],
)
def test_configure_falls_back_from_rivet_log_level_to_log_level(monkeypatch, variables, level):
    for name, value in variables.items():
        monkeypatch.setenv(name, value)
    with unconfigured() as logger:
        configure()
        assert logger.level == level


def test_a_level_in_code_wins_over_the_variables(monkeypatch):
    monkeypatch.setenv("RIVET_LOG_LEVEL", "error")
    monkeypatch.setenv("LOG_LEVEL", "error")
    with unconfigured() as logger:
        configure("debug")
        assert logger.level == logging.DEBUG


def test_configure_names_an_unknown_log_level(monkeypatch, capsys):
    monkeypatch.setenv("LOG_LEVEL", "verbose")
    with unconfigured():
        configure()
    assert "LOG_LEVEL 'verbose' is not a log level" in capsys.readouterr().err


def test_configure_adds_ts_and_target_when_the_variables_are_1(monkeypatch, capsys):
    monkeypatch.setenv("RIVET_LOG_TIMESTAMP", "1")
    monkeypatch.setenv("RIVET_LOG_TARGET", "1")
    with unconfigured():
        configure()
        logging.getLogger("rivetkit.actor").warning("shown")
    level, ts, target, msg = capsys.readouterr().err.split()
    assert (level, target, msg) == ("level=warn", "target=rivetkit.actor", 'msg="shown"')
    assert ts.startswith("ts=") and int(ts.removeprefix("ts=")) > 1_700_000_000_000


def test_registry_refuses_a_log_level_that_is_no_rivet_word():
    with pytest.raises(ValueError, match="log_level must be one of trace, debug"):
        Registry(log_level="warning")


def test_start_logs_at_the_registrys_level_and_gives_it_to_the_rust_half(monkeypatch):
    levels = []

    class NativeRegistry(FakeNativeRegistry):
        async def serve(self, config, on_active_actor_count):
            levels.append((self.log_level, logging.getLogger("rivetkit").level))

    async def shutdown_telemetry():
        pass

    native = types.SimpleNamespace(Registry=NativeRegistry, shutdown_telemetry=shutdown_telemetry)
    monkeypatch.setattr("rivetkit.registry._native", native)
    monkeypatch.setenv("RIVET_LOG_LEVEL", "error")
    with unconfigured():
        Registry(log_level="info").start()
    assert levels == [("info", logging.INFO)]


@pytest.mark.parametrize("fails", [False, True])
def test_start_sets_up_logging_then_serves_then_flushes_trace_export(monkeypatch, fails):
    seen = []

    class NativeRegistry(FakeNativeRegistry):
        async def serve(self, config, on_active_actor_count):
            seen.append(("serve", len(logging.getLogger("rivetkit").handlers)))
            if fails:
                raise RuntimeError("serving failed")

    async def shutdown_telemetry():
        seen.append("shutdown_telemetry")

    native = types.SimpleNamespace(Registry=NativeRegistry, shutdown_telemetry=shutdown_telemetry)
    monkeypatch.setattr("rivetkit.registry._native", native)
    with unconfigured(), pytest.raises(RuntimeError) if fails else contextlib.nullcontext():
        Registry().start()
    assert seen == [("serve", 1), "shutdown_telemetry"]
