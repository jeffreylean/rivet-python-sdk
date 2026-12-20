# rivetkit verification map

This directory is the maintained source for verifying the user-facing behavior of the rivetkit Python SDK. Read this index before you drive a host, then use the matching feature file as the recipe. `$S` is `.claude/skills/verify-rivetkit/scripts`, and every command runs from the repository root.

## Baseline preconditions

- The checkout's `.venv` is built, and `.venv/bin/python $S/verify.py doctor` prints no `PROBLEM:` line.
- No other run serves port 6420. `$S/engine-lock.sh` waits for the engine lock and refuses when the port is served outside it.
- The host for the recipe is launched with `$S/engine-lock.sh .venv/bin/python $S/verify.py launch <host>` in the background, and its output shows `READY .rivetkit/verify/<run>`.
- Each launch starts from an empty engine data directory, so no actor exists until a call creates it.
- The differential recipe needs Node 24.5 or later and `npm ci` run once in `tests/parity/ts_host`.

## Driving conventions

- Pick a fresh `--key` for each journey, such as `demo-$(date +%s)`, so no journey sees another's actor.
- Pass arguments, params and input as JSON. A string argument needs its JSON quotes, such as `'"news"'`.
- Drive through `verify.py call` and `verify.py request`, which use the gateway's public routes and `rivetkit.client`. Do not call an SDK method that a user would not call.
- Read back a change with a second call before you claim it.
- Change one host at a time. To drive another host, `stop` the run and `launch` the other.

## Proof and skip reporting

- A proof names the run directory under `.rivetkit/verify/` and quotes the `transcript.jsonl` lines of the action and of the read-back.
- A failure quotes the record, the status or error code, and the matching lines of the run's `host.log`.
- Report an entry point you could not reach with the command you tried and the precondition that was missing. Do not report it as verified through another entry point.
- After each journey, `stop` and then `doctor`, which must show no launched run.

## Feature entry contract

Each feature file starts with an H1 title and one paragraph describing the user-visible behavior. It then uses exactly four H2 sections in this order.

1. `Sub-features` lists short IDs with one line for each behavior.
2. `How to get to it (user POV)` lists every user entry point.
3. `Driving it with verify.py` starts with `Preconditions:` and uses labeled bullets that pair each user action with an exact command and observable result.
4. `Gotchas` lists traps that can waste or invalidate a verification run.

Keep implementation details out of the map. Name only user paths, stable handles, required state, commands, and observable proof.

## Features

- [Actions](./actions.md) covers HTTP actions in JSON and CBOR, the client, create input, user errors, internal errors, unknown actions and the action timeout.
- [Connections and events](./connections-events.md) covers client connections, connection params, `on_before_connect` refusals, broadcasts and subscriptions.
- [Plain HTTP](./plain-http.md) covers `on_request` with methods, query, headers, status, streamed bodies and errors.
- [Parity with TypeScript](./typescript-parity.md) covers the differential tests that run the TypeScript SDK 3.1.4 beside this one.

Not mapped yet: SQL beyond the examples, schedules and cron, fork, raw WebSockets (`on_websocket`), tracing and metrics, the inspector, and `rivetkit.testing.serve`. Their engine tests in `tests/engine/` show how they behave.
