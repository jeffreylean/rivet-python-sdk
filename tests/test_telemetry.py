"""The Rust half's log lines and trace export. The subscriber is process-wide and installs once,
so each case runs in a fresh process."""

from __future__ import annotations

import json

import pytest
from fresh_process import run

EXPORT_ON = {"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT": "http://127.0.0.1:9/v1/traces"}
EXPORT_FAILS = {**EXPORT_ON, "OTEL_EXPORTER_OTLP_TRACES_PROTOCOL": "carrier-pigeon"}
"""Trace export that cannot start: the first registry logs a warning, a Rust log line that needs
no engine."""
WARNING = "OpenTelemetry trace export could not be initialized"


@pytest.mark.parametrize("level", [{}, {"RIVET_LOG_LEVEL": "silent"}])
def test_trace_export_starts_with_a_registry_and_shuts_down_quietly_once(level):
    code = """
import asyncio

async def shut_down():
    await rivetkit.shutdown_telemetry()
    await rivetkit.shutdown_telemetry()

rivetkit.Registry()
asyncio.run(shut_down())
"""
    assert run(code, **EXPORT_ON, **level) == ""


def test_the_first_registry_logs_one_logfmt_line_without_colors():
    [line] = run("rivetkit.Registry()\nrivetkit.Registry()", **EXPORT_FAILS).splitlines()
    assert line.startswith("ts=") and " level=warn " in line
    assert f'message="{WARNING}"' in line and "carrier-pigeon" in line
    assert "target=" not in line and "\x1b" not in line


def test_rivet_log_target_adds_the_target():
    [line] = run("rivetkit.Registry()", **EXPORT_FAILS, RIVET_LOG_TARGET="1").splitlines()
    assert " target=" in line


def test_rust_log_ansi_color_colors_the_line():
    [line] = run("rivetkit.Registry()", **EXPORT_FAILS, RUST_LOG_ANSI_COLOR="1").splitlines()
    assert "\x1b[" in line


def test_rust_log_format_gcp_writes_google_cloud_json():
    [line] = run("rivetkit.Registry()", **EXPORT_FAILS, RUST_LOG_FORMAT="gcp").splitlines()
    entry = json.loads(line)
    assert entry["severity"] == "WARNING" and entry["message"] == WARNING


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
    assert " level=warn " in naming and f"variable={name} value=warning" in naming
    assert WARNING in warning


def test_importing_rivetkit_installs_no_subscriber():
    # The level set after the import still applies, so the import installed nothing.
    code = "import os\nos.environ['RIVET_LOG_LEVEL'] = 'silent'\nrivetkit.Registry()"
    assert run(code, **EXPORT_FAILS) == ""


@pytest.mark.parametrize("level, shown", [("silent", False), ("warn", True)])
def test_the_first_registrys_log_level_wins_over_the_variables(level, shown):
    code = f"rivetkit.Registry(log_level={level!r})\nrivetkit.Registry(log_level='silent')"
    stderr = run(code, **EXPORT_FAILS, RIVET_LOG_LEVEL="warn" if level == "silent" else "silent")
    assert (WARNING in stderr) == shown
