"""The Rust half's log lines and trace export. The subscriber is process-wide and installs once,
so each case runs in a fresh process."""

from __future__ import annotations

import os
import subprocess
import sys

import pytest

EXPORT_ON = {"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT": "http://127.0.0.1:9/v1/traces"}
EXPORT_FAILS = {**EXPORT_ON, "OTEL_EXPORTER_OTLP_TRACES_PROTOCOL": "carrier-pigeon"}
"""Trace export that cannot start: the first registry logs a warning, a Rust log line that needs
no engine."""
WARNING = "OpenTelemetry trace export could not be initialized"


def run(code: str, **env: str) -> str:
    """Runs `code` after `import rivetkit` in a fresh process with `env` and none of the log
    and OTel variables of this one. Returns its stderr; fails when it exits with an error."""
    names = ("RIVET_LOG_LEVEL", "LOG_LEVEL", "RUST_LOG")
    clean = {
        name: value
        for name, value in os.environ.items()
        if name not in names and not name.startswith("OTEL_")
    }
    done = subprocess.run(
        [sys.executable, "-c", f"import rivetkit\n{code}"],
        env={**clean, **env},
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert done.returncode == 0, done.stderr
    return done.stderr


@pytest.mark.parametrize("level", [{}, {"RIVET_LOG_LEVEL": "silent"}])
def test_trace_export_starts_with_a_registry_and_shuts_down_quietly(level):
    code = """
import asyncio

async def shut_down():
    await rivetkit._native.shutdown_telemetry()

rivetkit.Registry()
asyncio.run(shut_down())
"""
    assert run(code, **EXPORT_ON, **level) == ""


def test_the_first_registry_logs_one_line_without_colors_to_a_pipe():
    [line] = run("rivetkit.Registry()\nrivetkit.Registry()", **EXPORT_FAILS).splitlines()
    assert " WARN " in line and WARNING in line and "carrier-pigeon" in line
    assert "\x1b" not in line


@pytest.mark.parametrize(
    "level",
    [
        {"RIVET_LOG_LEVEL": "fatal"},
        {"LOG_LEVEL": "error", "RUST_LOG": "warn"},
        # A `RUST_LOG` directive: only the lines of this target.
        {"RUST_LOG": "no_such_target"},
    ],
)
def test_the_log_level_variables_hide_the_warning(level):
    assert run("rivetkit.Registry()", **EXPORT_FAILS, **level) == ""


@pytest.mark.parametrize("name", ["RIVET_LOG_LEVEL", "LOG_LEVEL"])
def test_a_level_variable_with_an_unknown_word_logs_at_warn_and_names_it(name):
    naming, warning = run("rivetkit.Registry()", **EXPORT_FAILS, **{name: "warning"}).splitlines()
    assert " WARN " in naming and f"{name} 'warning' is not a log level" in naming
    assert WARNING in warning


def test_importing_rivetkit_installs_no_subscriber():
    # The level set after the import still applies, so the import installed nothing.
    code = "import os\nos.environ['RIVET_LOG_LEVEL'] = 'silent'\nrivetkit.Registry()"
    assert run(code, **EXPORT_FAILS) == ""
