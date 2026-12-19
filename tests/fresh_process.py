"""Runs a snippet in a fresh Python process, for behavior that is process-wide or happens at exit."""

from __future__ import annotations

import os
import subprocess
import sys


def run(code: str, **env: str) -> str:
    """Runs `code` after `import rivetkit` in a fresh process with `env` and none of the log
    and OTel variables of this one. Returns its stderr; fails when it exits with an error."""
    names = ("RIVET_LOG_LEVEL", "LOG_LEVEL", "RIVET_LOG_TARGET", "RIVET_LOG_TIMESTAMP")
    clean = {
        name: value
        for name, value in os.environ.items()
        if name not in names and not name.startswith(("OTEL_", "RUST_LOG"))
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
