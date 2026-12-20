# Parity with TypeScript

The differential tests run the TypeScript SDK 3.1.4 beside this one on one local engine. A Python host serves `twin-py` in the pool `default`, a TypeScript host serves `twin-ts` in the pool `parity-ts`, and every scenario sends both the same thing and compares what comes back. Each SDK's client also calls both twins. A difference must be listed in `tests/parity/expected.py`, and a listed difference must still occur.

## Sub-features

- `parity-actions` compares HTTP actions in JSON and CBOR: values, errors, params, refusals and the timeout.
- `parity-requests` compares plain HTTP requests: status, headers and body, streamed bodies and errors.
- `parity-websockets` compares a connection over the gateway's JSON protocol and a WebSocket to an actor without `on_websocket`.
- `parity-clients` compares what the Python client and the TypeScript client each get from both twins.
- `parity-doc` checks that each documented difference quotes a DIVERGENCE row of `docs/parity.md`.

## How to get to it (user POV)

- `verify.py parity`, which keeps the report under `.rivetkit/verify/`.
- `RIVETKIT_PARITY_TEST=1 .venv/bin/python -m pytest tests/parity` with `RIVETKIT_STORAGE_PATH` and `RIVETKIT_ENGINE_AUTO_DOWNLOAD=1` set, under the engine lock.
- The `parity` job in `.github/workflows/ci.yml`.
- `.venv/bin/python -m pytest tests/test_parity_doc.py` for `parity-doc`, which needs no engine.

## Driving it with verify.py

Preconditions:

- No run is launched from this checkout, since the tests start their own engine.
- `npm ci` has run in `tests/parity/ts_host`, and `doctor` shows Node 24.5 or later.

- **Whole suite.** Run `$S/engine-lock.sh .venv/bin/python $S/verify.py parity`. The last line of `pytest.log` reads `N passed`, with no failure.
- **One area.** Run `$S/engine-lock.sh .venv/bin/python $S/verify.py parity -k "websocket"`. Only the WebSocket scenarios run.
- **A new difference.** When a test fails, its message lists each path where the twins differ with both sides' values. Decide whether docs/parity.md records it. If it does, add the path to `DOCUMENTED` in `tests/parity/expected.py` with the TypeScript-column text of its DIVERGENCE row. If not, add it to `FINDINGS` with a note, and report it.
- **A gone difference.** A test that fails because a listed path no longer differs means the behavior changed. Remove the entry, and update the row of docs/parity.md that it cited.
- **Doc check.** Run `.venv/bin/python -m pytest -q tests/test_parity_doc.py`. Every test passes.

## Gotchas

- The TypeScript host joins the engine the Python host started. Its pool keeps each twin on its own host, so a scenario never compares a twin with itself.
- A Python set iterates in hash order, which for a `str` changes with each process, so the scenarios send sets of small ints only.
- The first run downloads the engine and installs nothing else. `npm ci` is a separate step.
- The TypeScript client in CBOR does not escape `["$USD", 5]`, so both twins fail to read it. That scenario differs only in the error group.
