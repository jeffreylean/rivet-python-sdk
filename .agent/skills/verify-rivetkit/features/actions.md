# Actions

An action is a method of an actor class marked `@action`. A client calls it by name with arguments and gets its return value, or the error it raised, through the engine's gateway. The first call with a key creates the actor, and the create input reaches `on_create`.

## Sub-features

- `action-http-json` calls an action over HTTP in the JSON encoding.
- `action-http-cbor` calls the same action in the CBOR encoding.
- `action-client` calls it through `rivetkit.client`.
- `action-create-input` passes create input to `on_create` on the first call only.
- `action-state` keeps what an action wrote for the next call.
- `action-user-error` fails with HTTP 400, group `user`, and the code and metadata the actor raised.
- `action-internal-error` fails with HTTP 500 `internal_error` and hides the exception's text.
- `action-unknown` fails with HTTP 404 `actor.action_not_found`.
- `action-timeout` fails a call that runs past `ActorOptions(action_timeout=...)`.

## How to get to it (user POV)

- `POST /gateway/<actor>/action/<name>?rvt-namespace=default&rvt-method=getOrCreate&rvt-key=<key>&rvt-pool=default` with `{"args": [...]}`, as the README's curl example shows.
- `await client.get_or_create(<actor>, <key>).<name>(...)` with `rivetkit.client.Client`.
- An action call over a client connection, which [Connections and events](./connections-events.md) covers.

## Driving it with verify.py

Preconditions:

- `examples/counter.py` is launched for the counter steps, and `tests/parity/python_host.py` for the `twin-py` steps.
- The key `demo` has no actor yet in this run.

- **Create with input.** Call `increment` with create input. Run `.venv/bin/python $S/verify.py call counter increment 5 --key demo --input '{"start": 10}'`. Status `200` and `body` `{"output": 15}`.
- **Read back.** Call again without input. Run `.venv/bin/python $S/verify.py call counter increment 1 --key demo --via client`. `returned` is `16`, which proves the first call's write persisted and the input was ignored.
- **CBOR.** Run `.venv/bin/python $S/verify.py call counter increment 1 --key demo --encoding cbor`. Status `200` and `body` `{"output": 17}`.
- **User error.** Run `.venv/bin/python $S/verify.py call counter increment 0 --key demo`. Exit code `1`, status `400`, and `body` has group `user`, code `bad_amount`, message `amount must be a positive integer` and metadata `{"amount": 0}`.
- **User error through the client.** Run `.venv/bin/python $S/verify.py call counter increment 0 --key demo --via client`. `raised` is `UserError` with the same code and metadata.
- **Internal error.** With `tests/parity/python_host.py` launched, run `.venv/bin/python $S/verify.py call twin-py explode --key k1`. Status `500`, group `core`, code `internal_error`, and no `secret-detail-7f3a` in the record. `host.log` has the traceback.
- **Unknown action.** Run `.venv/bin/python $S/verify.py call twin-py missing --key k1`. Status `404`, group `actor`, code `action_not_found`.
- **Timeout.** Run `.venv/bin/python $S/verify.py call twin-py slow --key k1`. `twin-py` has a 1 s action timeout and `slow` sleeps 3 s, so the call fails after about 1 s with status `408`, group `actor` and code `action_timed_out`.

## Gotchas

- `rvt-input` and `--input` count only on the call that creates the actor. A later call with other input still sees the first value.
- Python raises `TypeError` for a call with more or fewer arguments than the method takes, so the client gets HTTP 500 `internal_error`, where a TypeScript actor ignores extra arguments.
- An action that returns nothing answers `null`. A TypeScript actor answers `undefined`.
- Each launch starts from an empty engine, so `demo` starts over after a new `launch`.
