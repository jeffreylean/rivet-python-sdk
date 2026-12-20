---
name: verify-rivetkit
description: Launch, drive and prove the rivetkit Python SDK the way its users do. A host script serves actors on a local Rivet engine, and a client calls them over the gateway's HTTP and WebSocket routes or with rivetkit.client. Also runs the differential tests against the TypeScript SDK 3.1.4. Use it to show that a change to actors, actions, errors, plain HTTP, connections, events or the client works on a real engine, or that it still matches TypeScript.
---

# Verify rivetkit

The surface is a Python library. A user writes a host script that registers actor classes on a `Registry` and calls `registry.start()`, which starts or reuses a local Rivet engine and joins it. Clients then call the actors through the engine's gateway: HTTP actions, plain HTTP requests to `on_request`, WebSocket connections with events, and the Python client `rivetkit.client.Client`. A second surface, the in-process helper `rivetkit.testing.serve`, has its own tests in `tests/engine/test_testing_serve.py` and is not driven here.

Every command below runs from the repository root of the checkout under test, with that checkout's `.venv` built (`maturin develop` or the build steps in CONTRIBUTING.md). The skill lives in `.agent/skills/verify-rivetkit/`, and `.claude/skills/verify-rivetkit` is a symlink to it. The helpers are in `.agent/skills/verify-rivetkit/scripts/`; this file calls that directory `$S`.

```sh
S=.agent/skills/verify-rivetkit/scripts
```

## One engine per machine

The local engine always binds `127.0.0.1:6420` (API and gateway) and `6421`. Only one engine runs per machine, and every checkout's engine suite, differential tests and verification runs share those ports. Never drive an engine that another run started.

- Run every command that starts an engine under `$S/engine-lock.sh`. It takes the lock directory `$RIVETKIT_ENGINE_LOCK` (default `/tmp/rivetkit-engine.lock`), waits while a live process holds it, takes over a lock whose holder died, and refuses with exit code 3 when port 6420 is already served outside the lock. A host stops the engine it started only when its actors stop within the 4-second local shutdown cap. Past the cap the host exits first, and on macOS nothing then stops the engine, so it serves every later run. When the command ends, `engine-lock.sh` therefore stops the engine it started, by PID, before releasing the lock.
- When another tool on this machine guards the engine with its own lock directory, point `RIVETKIT_ENGINE_LOCK` at that directory so both wait for each other.
- `verify.py launch` refuses with exit code 3 when this checkout already has a launched run.

## Launch

Start a host under the lock and leave it running in the background. In Claude Code, use `run_in_background` for this command.

```sh
$S/engine-lock.sh .venv/bin/python $S/verify.py launch examples/counter.py
```

- `launch` gives the host an empty engine data directory of its own, sets `RIVETKIT_ENGINE_AUTO_DOWNLOAD=1`, and removes `RIVET_ENDPOINT`, `RIVET_ENGINE`, `RIVET_TOKEN` and `RIVET_NAMESPACE` from its environment, so a shell with production variables never sends the host to production.
- Ready is the line `READY .rivetkit/verify/<run>`. `launch` prints it once the engine answers `/health` and the host's registry shows up as a node in the pool `default`, so a call routes to the host. The first launch on a machine downloads the engine and can take a minute.
- Any host script works. `examples/counter.py` and `examples/chat_room.py` are the user-facing ones. `tests/parity/python_host.py` serves `twin-py`, an actor with an action, an error and an HTTP route for each feature in the map.
- Teardown is `stop`, under Cleanup.

## Doctor

Run this first, and again whenever anything looks off. It changes nothing.

```sh
.venv/bin/python $S/verify.py doctor
```

It prints the checkout and HEAD, where `rivetkit` imports from, the engine lock holder, the launched run, the engine's health, the nodes in pool `default`, and Node for the differential tests. It exits 1 and prints a `PROBLEM:` line when port 6420 is served by something other than a run of this checkout, the host exited, the host did not join, or the host runs code from another commit than HEAD.

## Drive

Drive the launched host with `verify.py` the way a user calls it. Each command prints one JSON record of the request and what came back, and appends it to the run's `transcript.jsonl`. Arguments, params and input are JSON.

```sh
# An HTTP action through the gateway, in JSON or CBOR.
.venv/bin/python $S/verify.py call counter increment 5 --key demo --input '{"start": 10}'
.venv/bin/python $S/verify.py call counter increment 0 --key demo --encoding cbor
# The same action through rivetkit.client.
.venv/bin/python $S/verify.py call counter increment 1 --key demo --via client
# A client connection that subscribes to an event, calls an action and collects the events.
.venv/bin/python $S/verify.py call twin-py shout '"news"' 1 --key k --via connection --listen news
# A plain HTTP request to on_request.
.venv/bin/python $S/verify.py request twin-py /echo?q=1 --key k --method POST --body hi --header x-test:yes
```

- `call` exits 0 when the action returned and 1 when it failed, and records the error's group, code, message and metadata.
- `--params` sends connection params, which reach `on_before_connect`. `--input` is the create input, which reaches `on_create` only on the call that creates the actor.
- The feature map in [`features/README.md`](features/README.md) gives the recipe for each feature. Read it before you drive.
- To compare with the TypeScript SDK 3.1.4, run the differential tests. Stop any launched run first, since they start their own engine:

```sh
$S/engine-lock.sh .venv/bin/python $S/verify.py parity -k "action and json"
```

## Evidence

- Every run writes to `.rivetkit/verify/<UTC time>-<host or parity>/`, which git ignores and no helper deletes.
- A launched run keeps `launch.json` (host, PIDs, commit, start and stop times, exit code), `host.log` (the host's stdout and stderr, including the engine's log lines), and `transcript.jsonl` (every `call` and `request`).
- A parity run keeps `pytest.log` with each test's outcome and `junit.xml`.
- A proof drives the real user path: a host script and the gateway or the client, never a private method of the SDK. It records the action and the state after it, such as a second `call` that reads back what the first one changed. It shows a side effect where there is one, such as the event a broadcast sent or the row an action wrote, read through another action. When a journey fails because the host lacks something it needs, report the failure and the reason. Never weaken the journey to make it pass.
- Name the run directory in your report, and quote the transcript lines that prove the claim.

## Cleanup

```sh
.venv/bin/python $S/verify.py stop
```

`stop` signals the supervisor that `launch` started, by its PID from `.rivetkit/verify/current.json`, never by process name. The supervisor sends SIGINT to the host, which drains its actors and stops the engine it started. `stop` waits until the supervisor and the host have exited and port 6420 is free, then `engine-lock.sh` releases the lock. It deletes the run's engine data directory and `current.json`, and keeps the run directory. Run `stop` after every failed attempt too, then `doctor`, which must report no launched run and no `PROBLEM:` line.

## Helpers

- `$S/engine-lock.sh <command> [args...]` runs one command under the machine-wide engine lock.
- `$S/verify.py doctor | launch <host.py> | call ... | request ... | stop | parity [pytest args]`. `--help` on each subcommand lists its options.
- `verify.py` reuses `tests/engine/gateway.py` for the gateway's routes, and `parity` runs `tests/parity`, whose README is its module docstrings: `tests/parity/conftest.py` for setup and `tests/parity/expected.py` for the differences it expects.
