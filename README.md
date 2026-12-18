# rivetkit for Python

Host [Rivet](https://github.com/rivet-dev/rivet) actors in a Python process. You write an actor as a class, keep its durable data in the actor's SQLite database, and expose methods as actions. Any Rivet client can call those actions through the Rivet gateway.

The package has two halves. The Rust half binds `rivetkit-core`, the engine-facing runtime that Rivet's own SDKs use. The Python half runs your actor classes on `asyncio`.

## Requirements

- Python 3.10 or later.
- A Rust toolchain from [rustup](https://rustup.rs). `rust-toolchain.toml` selects the version.
- A checkout of Rivet 3.1.4 (commit `97643ff31`) at `../opensources/rivet`, relative to this repository. `Cargo.toml` builds `rivetkit-core` from that path:

```text
<parent>/
	rivet-python-sdk/    this repository
	opensources/rivet/   the Rivet checkout
```

## Build

1. Create a virtual environment and install the build and test tools:

	```sh
	python3 -m venv .venv
	.venv/bin/pip install 'maturin>=1.16,<2' cbor2 pytest
	```

2. Build the Rust half and install `rivetkit` into the virtual environment:

	```sh
	.venv/bin/maturin develop
	```

	The first build compiles `rivetkit-core` and its dependencies. Run the same command again after you change a `.rs` file.

3. Run the tests. They need no engine:

	```sh
	.venv/bin/python -m pytest -q
	```

## Run the example

[`examples/counter.py`](examples/counter.py) defines a `Counter` actor:

- `on_migrate` creates the `counter` table on every start.
- `on_create` inserts the first row once, starting from the `start` value of the create input.
- The `increment` action adds to the count and returns the new value. It raises a `UserError` when the amount is not a positive integer.

Start the host:

```sh
RIVETKIT_ENGINE_AUTO_DOWNLOAD=1 RIVETKIT_STORAGE_PATH=/tmp/rivet-demo \
	.venv/bin/python examples/counter.py
```

When `RIVET_ENDPOINT` is not set, the host starts a local Rivet engine and connects to it. These variables control that engine:

| Variable | Effect |
| --- | --- |
| `RIVETKIT_ENGINE_AUTO_DOWNLOAD=1` | Downloads the engine binary when it is missing. Without it, a missing binary stops the host. |
| `RIVET_RUN_ENGINE_PORT` | The engine port. The default is 6420. |
| `RIVETKIT_STORAGE_PATH` | The engine keeps its data in a `.rivetkit` directory inside this path. The default is your home directory. |

In a second terminal, call `increment` on the counter with key `demo`:

```sh
curl -X POST "http://127.0.0.1:6420/gateway/counter/action/increment?rvt-namespace=default&rvt-method=getOrCreate&rvt-key=demo&rvt-pool=default&rvt-input=oWVzdGFydAo" \
	-H "x-rivet-token: default" -H "content-type: application/json" -d '{"args": [5]}'
```

The first call creates the actor, so `on_create` receives the input `{"start": 10}` and the call returns `15` in `output`. Later calls skip `on_create` and ignore `rvt-input`. With `-d '{"args": [0]}'` the call fails with HTTP 400, group `user`, code `bad_amount` and metadata `{"amount": 0}`.

`rvt-input` is CBOR in URL-safe base64 without padding. This command encodes another input:

```sh
.venv/bin/python -c 'import base64, cbor2; print(base64.urlsafe_b64encode(cbor2.dumps({"start": 10})).rstrip(b"=").decode())'
```

Press Ctrl+C to stop the host. Its actors go to sleep before it exits.

## API reference

### Actors and actions

Subclass `Actor` and mark each action with `@action`. An action can be sync or async. `@action(name="getCount")` sets the name clients call. It is the method name by default. Methods whose names start with `_` or `on_` cannot be actions.

```python
from rivetkit import Actor, Registry, action


class Room(Actor):
    @action
    async def rename(self, title):
        await self.ctx.sql.execute("UPDATE room SET title = ?", title)
        return title


registry = Registry()
registry.register("room", Room)
registry.start()
```

The runtime passes the arguments of a call to the method as positional arguments. An action returns `None`, a `bool`, an `int` that fits in 64 bits, a finite `float`, a `str`, a `list` or `tuple` of these, or a `dict` with `str` keys.

One instance of the class lives for each start of an actor. Fields you set in `__init__` are lost when the actor sleeps.

### Lifecycle hooks

Hooks are async methods with empty defaults. The runtime runs a hook only when your class overrides it.

| Hook | When it runs | Time limit |
| --- | --- | --- |
| `on_migrate(self)` | Every start, first, inside one SQL transaction. | `on_migrate_timeout` |
| `on_create(self, input)` | The first start only, after `on_migrate`. `input` is the decoded create input, or `None`. | None |
| `on_wake(self)` | Every start, last. Requests wait until it finishes. | None |
| `on_sleep(self)` | When the actor starts to sleep. | The shutdown grace period |
| `on_destroy(self)` | When an awake actor is destroyed. | The shutdown grace period |

A hook that raises during a start fails the start, and the runtime logs the traceback. Callers then get HTTP 503. When `on_migrate` runs past its limit, it is cancelled and the start fails with group `actor`, code `callback_timed_out`. When the shutdown grace period ends, a running `on_sleep` or `on_destroy` is cancelled.

### Context

`self.ctx` describes the actor:

| Member | Description |
| --- | --- |
| `actor_id` | The actor ID. |
| `name` | The name the actor class is registered under. |
| `key` | The key segments, as a tuple of `str` and `float`. |
| `region` | The region the actor runs in. |
| `sql` | The actor's SQLite database. |
| `aborted` | `True` once the actor started to shut down, before `on_sleep` or `on_destroy` runs. |
| `sleep()` | Asks Rivet to put the actor to sleep. `on_sleep` runs, and the next request wakes the actor. |
| `destroy()` | Asks Rivet to destroy the actor. `on_destroy` runs, then Rivet deletes the actor and its database. A later `getOrCreate` call creates a new, empty actor. |

### SQL

The SQLite database is the only durable storage. This SDK has no actor state and no KV store, because Rivet 3 deprecates both.

- `await self.ctx.sql.execute(sql, *params)` runs one statement with positional `?` parameters. A parameter is `None`, `bool`, `int`, `float`, `str`, `bytes`, `bytearray`, or `memoryview`.
- The result is a `SqlResult`, a sequence of rows. Each row is a `dict` of column name to value. `result.one()` returns the single row, and `columns`, `changes`, and `last_insert_row_id` describe the statement.
- `async with self.ctx.sql.transaction():` runs the block in one transaction. The transaction commits when the block ends and rolls back when the block raises. `execute` calls inside the block run in the transaction. Transactions do not nest.

### Errors

- Raise `UserError(message, code="...", metadata=...)` to send an error to the client. The client gets HTTP 400 with group `user`, the code, the message, and the metadata.
- Any other exception from an action reaches the client as HTTP 500 with code `internal_error`, and the runtime logs its traceback.
- `RivetError(group, code, message, metadata=...)` is a structured error. Errors from Rivet arrive as `RivetError`. Metadata must be JSON-serializable.
- When an action runs past `action_timeout`, the client gets HTTP 408 with code `action_timed_out`. An async action is also cancelled.

### Options

Pass `ActorOptions` when you register an actor. Every value is in seconds and must be a finite number greater than zero.

```python
from rivetkit import ActorOptions

registry.register("room", Room, options=ActorOptions(sleep_timeout=300, action_timeout=10))
```

| Option | Default | Description |
| --- | --- | --- |
| `sleep_timeout` | Rivet's default, 30 | Idle time before the actor starts to sleep. |
| `sleep_grace_period` | Rivet's default, 15 | The whole shutdown window for sleep and destroy. |
| `on_migrate_timeout` | 30 | Time limit for `on_migrate`. |
| `action_timeout` | 60 | Time limit for one action. |

### Registry

- `Registry.register(name, cls, options=ActorOptions())` hosts an actor class. It raises at once when the class or the options are invalid.
- `Registry.start()` serves the actors until the process gets SIGINT or SIGTERM. It blocks.
- `await Registry.serve()` serves on an event loop that is already running, until `Registry.shutdown()`.

## Not yet supported

- Connections and events.
- Schedules.
- Raw HTTP and WebSocket handlers.
- A Python client library. Call actions through the gateway.
- Named SQL bindings, such as `:name` and `$name`.
- More than one statement in one `execute` call.
- Rivet's tagged values, such as `["$BigInt", "..."]`. They arrive as plain lists.
- Windows.
