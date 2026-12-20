# Rivet Python SDK

[![CI](https://github.com/jeffreylean/rivet-python-sdk/actions/workflows/ci.yml/badge.svg)](https://github.com/jeffreylean/rivet-python-sdk/actions/workflows/ci.yml)

Write [Rivet](https://rivet.dev) actors in Python. The package is `rivetkit`.

A Rivet actor is a unit of code and data with its own SQLite database, addressed by a name and a key. Rivet creates the actor on the first call for its key and sends every later call to it. The actor sleeps when it is idle, and Rivet wakes it for the next call or a due schedule. [Rivet](https://github.com/rivet-dev/rivet) is open source.

With this SDK you write an actor as a Python class and expose its methods as actions. Any Rivet client can call the actions through the Rivet gateway, over HTTP or over a WebSocket connection that also receives the actor's events. `rivetkit.client` is such a client, for backends, for other actors and for tests.

This is an independent SDK built by the community. It is not an official Rivet project.

The package has two halves. The Rust half binds Rivet's `rivetkit-core` 3.1.4, the engine-facing runtime that Rivet's own SDKs use, through [PyO3](https://pyo3.rs). The Python half runs your actor classes on `asyncio`. The SDK follows Rivet's TypeScript SDK 3.1.4. [docs/parity.md](docs/parity.md) compares the two SDKs, one capability per row, and lists what this SDK does differently and what it lacks.

## Quick look

This actor keeps a count in its SQLite database and exposes `increment` as an action. `registry.start()` hosts it, and outside production it starts a local Rivet engine on port 6420:

```python
from rivetkit import Actor, Registry, action


class Counter(Actor):
    async def on_migrate(self, is_new):
        await self.ctx.sql.execute(
            "CREATE TABLE IF NOT EXISTS counter (id INTEGER PRIMARY KEY, count INTEGER NOT NULL)"
        )

    async def on_create(self, input):
        await self.ctx.sql.execute("INSERT INTO counter (id, count) VALUES (1, 0)")

    @action
    async def increment(self, amount=1):
        result = await self.ctx.sql.execute(
            "UPDATE counter SET count = count + ? WHERE id = 1 RETURNING count", amount
        )
        return result.one()["count"]


registry = Registry()
registry.register("counter", Counter)
registry.start()
```

A client in another process calls the counter with key `demo`. Rivet creates that actor on the first call:

```python
import asyncio

from rivetkit.client import Client


async def main():
    async with Client("http://127.0.0.1:6420") as client:
        counter = client.get_or_create("counter", ["demo"])
        print(await counter.increment(5))


asyncio.run(main())
```

The first run prints `5`, and each later run adds 5.

## Status

- `rivetkit` 0.1.0 is an alpha release. It is not on PyPI. Install it from source or from a wheel that CI builds. See [Install](#install).
- It runs on CPython 3.10 to 3.14, on Linux with glibc 2.28 or later, Linux with musl 1.2 or later, and macOS. [Install](#install) lists the wheels. Windows and free-threaded Python builds are not supported.
- [Not yet supported](#not-yet-supported) lists what TypeScript's SDK has and this one lacks.

## Features

- Actors as classes, with sync or async methods as actions. See [Actors and actions](#actors-and-actions).
- Lifecycle hooks for migration, creation, forks, wake, sleep and destruction. See [Lifecycle hooks](#lifecycle-hooks).
- A SQLite database in each actor, with transactions. See [SQL](#sql).
- Connections with params and per-connection hooks, and events sent to subscribed connections. See [Connections](#connections) and [Events](#events).
- Plain HTTP requests and plain WebSockets, served by the actor. See [Plain HTTP](#plain-http) and [Plain WebSockets](#plain-websockets).
- Schedules and cron jobs that survive sleep and restarts. See [Schedules](#schedules) and [Cron jobs](#cron-jobs).
- Background work that runs after an action returns, with or without keeping the actor awake. See [Background work](#background-work).
- Errors with a code and metadata that reach the client. See [Errors](#errors).
- A client for backends, for tests and for calls from one actor to another. See [Client](#client) and [Calling other actors](#calling-other-actors).
- Forks of an actor, with a copy of its database. See [Forking](#forking).
- A test helper that serves a registry inside a test. See [Testing](#testing).
- Health checks, Prometheus metrics, structured logs and OpenTelemetry traces. See [Running in production](#running-in-production).

## Install

The package is not on PyPI. Install it from source, or from a wheel that CI builds.

### From source

Installing from source compiles the Rust half, `rivetkit-core` included, so the machine needs a Rust toolchain from [rustup](https://rustup.rs).

```sh
git clone https://github.com/jeffreylean/rivet-python-sdk
cd rivet-python-sdk
python3 -m venv .venv
.venv/bin/pip install .
```

To install into another project's environment, run that environment's pip on the checkout, such as `/path/to/app/.venv/bin/pip install /path/to/rivet-python-sdk`.

### From a wheel

Each CI run uploads these wheels and a source package as workflow artifacts:

| Platform | Wheel tag | Runs on |
| --- | --- | --- |
| Linux x86_64 | `manylinux_2_28_x86_64` | glibc 2.28 or later: RHEL 8, Debian 10, Ubuntu 20.04, Amazon Linux 2023 and newer |
| Linux aarch64 | `manylinux_2_28_aarch64` | the same, on arm64 machines such as AWS Graviton |
| Linux x86_64 with musl | `musllinux_1_2_x86_64` | musl 1.2 or later: Alpine 3.13 and newer |
| Linux aarch64 with musl | `musllinux_1_2_aarch64` | the same, on arm64 machines |
| macOS arm64 | `macosx_11_0_arm64` | macOS 11 or later on Apple silicon |
| macOS x86_64 | `macosx_10_12_x86_64` | macOS 10.12 or later on Intel |

Each wheel is named `rivetkit-0.1.0-cp310-abi3-<tag>.whl`. It uses CPython's stable ABI, so one wheel serves Python 3.10 and later. CI tests each one on Python 3.10 to 3.14, the musl wheels in Alpine's Python images. Free-threaded Python builds, such as 3.14t, cannot load it. On Intel Macs, pip builds the `cbor2` dependency from source, because `cbor2` 6.3 publishes no wheel for them, so that machine needs a Rust toolchain from rustup.

From a run of the [CI workflow](https://github.com/jeffreylean/rivet-python-sdk/actions/workflows/ci.yml), download the artifact for your platform, such as `wheel-linux-x86_64`. GitHub asks you to sign in to download it. Unzip it and install the wheel with pip, which also installs `cbor2`, `httpx`, `opentelemetry-api` and `websockets`:

```sh
/path/to/app/.venv/bin/pip install rivetkit-0.1.0-cp310-abi3-*.whl
```

To build a wheel yourself, see [Build a wheel](CONTRIBUTING.md#build-a-wheel).

## Quickstart

1. Install `rivetkit` from source into the checkout's `.venv`, as [From source](#from-source) shows.

2. Start the host of the counter in [`examples/counter.py`](examples/counter.py), the full version of the actor in [Quick look](#quick-look):

	```sh
	RIVETKIT_ENGINE_AUTO_DOWNLOAD=1 RIVETKIT_STORAGE_PATH=/tmp/rivet-demo \
		.venv/bin/python examples/counter.py
	```

	The host downloads the Rivet engine on the first run, starts it on port 6420 and joins it. [Counter](#counter) describes these variables.

3. In a second terminal, in the checkout, save the client from [Quick look](#quick-look) as `call_counter.py` and run it:

	```sh
	.venv/bin/python call_counter.py
	```

	It prints `5`.

4. Press Ctrl+C in the first terminal to stop the host.

[Run the examples](#run-the-examples) walks through each example, with calls over HTTP, WebSockets and `rivetkit.client`.

## Run the examples

### Counter

[`examples/counter.py`](examples/counter.py) defines a `Counter` actor:

- `on_migrate` creates the `counter` table on every start.
- `on_create` inserts the first row once, starting from the `start` value of the create input.
- The `increment` action adds to the count and returns the new value. It raises a `UserError` when the amount is not a positive integer.

Start the host:

```sh
RIVETKIT_ENGINE_AUTO_DOWNLOAD=1 RIVETKIT_STORAGE_PATH=/tmp/rivet-demo \
	.venv/bin/python examples/counter.py
```

When no endpoint is set, outside production, the host starts a local Rivet engine and connects to it. These variables control that engine:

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

The same calls from Python, with `rivetkit.client`:

```python
import asyncio

from rivetkit import UserError
from rivetkit.client import Client


async def main():
    async with Client("http://127.0.0.1:6420") as client:
        counter = client.get_or_create("counter", ["demo"], create_with_input={"start": 10})
        print(await counter.increment(5))
        try:
            await counter.increment(0)
        except UserError as error:
            print(error.code, error.metadata)


asyncio.run(main())
```

Press Ctrl+C to stop the host. Its actors go to sleep before it exits.

### Chat room

[`examples/chat_room.py`](examples/chat_room.py) defines a `ChatRoom` actor:

- `on_before_connect` refuses a client that does not send a `name` param.
- `on_connect` and `on_disconnect` keep the name of each open connection in a dict keyed by `conn.id`.
- The `post` action stores the message in SQLite and broadcasts the `message` event with the author's name, which it finds through `ctx.conn`.
- The `kick` action disconnects every connection of another member and broadcasts `kicked`.
- `history` and `members` return the stored messages and the connected names.

Start the host the same way as the counter:

```sh
RIVETKIT_ENGINE_AUTO_DOWNLOAD=1 RIVETKIT_STORAGE_PATH=/tmp/rivet-demo \
	.venv/bin/python examples/chat_room.py
```

An HTTP action call sends its connection params as JSON in the `x-rivet-conn-params` header:

```sh
curl -X POST "http://127.0.0.1:6420/gateway/chat_room/action/post?rvt-namespace=default&rvt-method=getOrCreate&rvt-key=lobby&rvt-pool=default" \
	-H "x-rivet-token: default" -H 'x-rivet-conn-params: {"name": "ann"}' \
	-H "content-type: application/json" -d '{"args": ["hello"]}'
```

Without the header, the call fails with HTTP 400 and code `name_required`.

To receive events, open a WebSocket to `/gateway/chat_room/connect` with the same `rvt-*` query. The client sends its options as subprotocols: `rivet`, `rivet_encoding.json`, `rivet_token.default`, and `rivet_conn_params.` followed by the URL-encoded JSON params. With [websocat](https://github.com/vi/websocat):

```sh
websocat --protocol 'rivet, rivet_encoding.json, rivet_token.default, rivet_conn_params.%7B%22name%22%3A%22bob%22%7D' \
	'ws://127.0.0.1:6420/gateway/chat_room/connect?rvt-namespace=default&rvt-method=getOrCreate&rvt-key=lobby&rvt-pool=default'
```

The server sends `Init` first. Then type one JSON message per line, such as these two:

```json
{"body": {"tag": "SubscriptionRequest", "val": {"eventName": "message", "subscribe": true}}}
{"body": {"tag": "ActionRequest", "val": {"id": 1, "name": "post", "args": ["hi"]}}}
```

The server answers the action with an `ActionResponse`, whose `id` it writes as `["$BigInt", "1"]`, and sends each `post` as an `Event` with the name and text in `args`. Rivet's gateway documentation (`docs/api/content/gateway/connect.mdx` in Rivet's repository) describes every message.

[`examples/chat_client.py`](examples/chat_client.py) does the same with `rivetkit.client`. It joins the `lobby` room with a name, prints each `message` event, posts one message and lists the members:

```sh
.venv/bin/python examples/chat_client.py ann "hi all"
```

Run it again in another terminal with another name to see both members' messages. Press Ctrl+C to leave.

### Reminders

[`examples/reminders.py`](examples/reminders.py) defines a `Reminders` actor:

- `remind(delay, text)` schedules `send_reminder` with the text, `delay` seconds from now, and returns the schedule ID.
- `send_reminder(text)` stores the text in SQLite with the ID of the schedule that ran it, from `ctx.scheduled_fire`, and broadcasts the `reminder` event.
- `pending()` lists the reminders that are not sent yet, and `cancel(id)` cancels one. `sent()` lists the sent reminders.
- `on_create` sets a job that runs `forget_old` once a day. It deletes the reminders sent more than a week ago.

Start the host the same way as the counter:

```sh
RIVETKIT_ENGINE_AUTO_DOWNLOAD=1 RIVETKIT_STORAGE_PATH=/tmp/rivet-demo \
	.venv/bin/python examples/reminders.py
```

This client subscribes to `reminder`, asks for a reminder in 3 seconds and prints it when it arrives:

```python
import asyncio

from rivetkit.client import Client


async def main():
    async with Client("http://127.0.0.1:6420") as client:
        reminders = client.get_or_create("reminders", ["demo"])
        async with reminders.connect() as conn:
            conn.on("reminder", print)
            await conn.remind(3, "stretch")
            print(await conn.pending())
            await asyncio.sleep(4)
        print(await reminders.sent())


asyncio.run(main())
```

The reminder is due even when no client is connected. The actor can sleep while it waits, and Rivet wakes it to send the reminder.

### Echo

[`examples/echo.py`](examples/echo.py) defines an `Echo` actor with no actions:

- `on_request` answers each plain HTTP request with its method and path as JSON. On `/ticks` it streams three server-sent events, one a second.
- `on_websocket` sends each message of a plain WebSocket back.

Start the host the same way as the counter:

```sh
RIVETKIT_ENGINE_AUTO_DOWNLOAD=1 RIVETKIT_STORAGE_PATH=/tmp/rivet-demo \
	.venv/bin/python examples/echo.py
```

A plain request goes to `/gateway/{actor}/request/{path}`, with the same `rvt-*` query as an action call. The actor sees `/{path}` and the rest of the query:

```sh
curl -X POST "http://127.0.0.1:6420/gateway/echo/request/hello?rvt-namespace=default&rvt-method=getOrCreate&rvt-key=demo&rvt-pool=default" \
	-H "x-rivet-token: default"
curl -N "http://127.0.0.1:6420/gateway/echo/request/ticks?rvt-namespace=default&rvt-method=getOrCreate&rvt-key=demo&rvt-pool=default" \
	-H "x-rivet-token: default"
```

The first command prints `{"method":"POST","path":"/hello"}`. The second prints a tick each second. A plain WebSocket goes to `/gateway/{actor}/websocket/{path}` in the same way, with the token in the subprotocol `rivet_token.default` next to `rivet`.

The same calls from Python:

```python
import asyncio

from rivetkit.client import Client


async def main():
    async with Client("http://127.0.0.1:6420") as client:
        echo = client.get_or_create("echo", ["demo"])
        response = await echo.fetch("/hello", method="POST")
        print(response.status, response.json())
        async with await echo.websocket() as socket:
            await socket.send("hi")
            print(await socket.recv())


asyncio.run(main())
```

### Document

[`examples/document.py`](examples/document.py) defines a `Document` actor:

- `on_migrate` creates the `document` table, with one row titled `Untitled`, on every start.
- `write(body)` replaces the body. `read()` returns the title, the body and `forked_from`.
- `on_fork` gives a fork the `title` of the fork input, and records in `forked_from` the ID of the document it was forked from.

Start the host the same way as the counter:

```sh
RIVETKIT_ENGINE_AUTO_DOWNLOAD=1 RIVETKIT_STORAGE_PATH=/tmp/rivet-demo \
	.venv/bin/python examples/document.py
```

This client writes a draft, forks the document and writes another draft to the fork:

```python
import asyncio

from rivetkit.client import Client


async def main():
    async with Client("http://127.0.0.1:6420") as client:
        original = client.get_or_create("document", ["doc-1"])
        await original.write("First draft")
        source_id = await original.resolve()
        copy = await client.fork("document", source_id, input={"title": "Copy of doc-1"})
        await copy.write("Second draft")
        print(await original.read())
        print(await copy.read())


asyncio.run(main())
```

The fork starts with the original's body and its own title, and each document keeps its own writes:

```text
{'title': 'Untitled', 'body': 'First draft', 'forked_from': None}
{'title': 'Copy of doc-1', 'body': 'Second draft', 'forked_from': '<ID of doc-1>'}
```

### Health and metrics routes

[`examples/health.py`](examples/health.py) hosts a `ping` actor and serves two routes beside it with the standard library's `http.server`: `/health` answers with `registry.health()` and `/metrics` with `registry.prometheus_metrics()`. They listen on port 3000, or on the port in `PORT`.

Start the host the same way as the counter:

```sh
RIVETKIT_ENGINE_AUTO_DOWNLOAD=1 RIVETKIT_STORAGE_PATH=/tmp/rivet-demo \
	.venv/bin/python examples/health.py
```

In a second terminal:

```sh
curl -i http://127.0.0.1:3000/health
curl http://127.0.0.1:3000/metrics
```

The first command prints status 200 and `{"status":"ok","runtime":"rivetkit","version":"0.1.0"}` once the host joined the engine, and status 503 with another status before that. The second prints the process's metrics in the Prometheus text format: those of Rivet's core and of its Tokio runtime, such as `rivet_rivetkit_info`.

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

The runtime passes the arguments of a call to the method as positional arguments. A call with more or fewer arguments than the method takes fails with `internal_error`, since calling the method raises `TypeError`, where TypeScript drops the extra ones and passes `undefined` for the missing ones. Give a parameter a default, or take `*args`, to accept calls that vary. Arguments, outputs, events, connection params and create input use the TypeScript SDK's values, with these Python types:

| TypeScript | Python |
| --- | --- |
| `null`, `undefined` | `None` |
| `boolean` | `bool` |
| `number`, `bigint` | `int`, `float` |
| `string` | `str` |
| `Uint8Array`, `ArrayBuffer` | `bytes`. `bytearray` and `memoryview` send as `bytes`. |
| `Array` | `list`. A `tuple` sends as a list. |
| `Set` | `set`. A `frozenset` sends as a set. Inside a set item or a `Map` key, lists arrive as tuples and sets as frozensets. |
| plain object | `dict` with `str` keys |
| `Map` | `dict` with a key that is not a `str` |
| `Date` | `datetime` with a timezone. It arrives in UTC. |

An `int` up to 2**53 - 1 either way reaches TypeScript as a `number`, and a larger one as a `bigint`, so no digits are lost. A whole number that TypeScript sends beyond 32 bits arrives as an `int`, though cbor-x writes it as a float. A value of another type raises `TypeError`, and the message names where the value sits, such as `a.b[1]`.

Three kinds of value come back from a Python actor otherwise than from a TypeScript actor:

- `None` always goes out as `null`. An action that returns nothing, or returns an `undefined` it was sent, answers `null`, where a TypeScript actor answers `undefined`.
- A `float` stays a `float`, even one that holds a whole number such as `3.0`. A TypeScript actor sends `3.0` as the integer `3`, which a Python client reads as an `int`.
- A CBOR map whose keys are not all strings arrives as a `dict` that keeps its keys, and goes back as a `Map`. A TypeScript actor turns such keys into strings.

The JSON encoding carries less, as it does in TypeScript. A `datetime` travels as ISO text and arrives as a `str`. NaN and the infinities become `None`. A `dict` with keys that are not `str` raises `TypeError`, and a `Map` that an actor returns reaches a JSON client as `{}`.

One instance of the class lives for each start of an actor. Fields you set in `__init__` are lost when the actor sleeps.

### Lifecycle hooks

Hooks have empty defaults. Override one with a sync or an async method; both type-check. The runtime runs a hook only when your class overrides it.

| Hook | When it runs | Time limit |
| --- | --- | --- |
| `on_migrate(self, is_new)` | Every start, first. `is_new` is `True` on the actor's first start. It runs in no transaction. | `on_migrate_timeout` |
| `on_create(self, input)` | The first start only, after `on_migrate`. `input` is the decoded create input, or `None`. | 5 seconds |
| `on_fork(self, fork)` | The first start of a fork, after `on_migrate`, in place of `on_create`. See [Forking](#forking). | 5 seconds |
| `on_wake(self)` | Every start, last. Requests wait until it finishes. | 30 seconds |
| `on_sleep(self)` | When the actor starts to sleep. | The shutdown grace period |
| `on_destroy(self)` | When an awake actor is destroyed. | The shutdown grace period |
| `on_before_action_response(self, name, args, output)` | After each action returned, before its output is sent. Returns the output to send. | `action_timeout`, of its own |

A hook that raises during a start fails the start, and the runtime logs the traceback. Callers then get HTTP 503. When a start hook runs past its limit, it is cancelled and the start fails with group `actor`, code `callback_timed_out`. The limits of `on_create`, `on_fork` and `on_wake` are those of Rivet's TypeScript runtime, which does not let an actor change them. When the shutdown grace period ends, a running `on_sleep` or `on_destroy` is cancelled.

When Rivet stops a start while `on_migrate` runs, as it does when the host loses its engine connection, `on_migrate` is cancelled and the start ends with group `actor`, code `stopping`. When the stop destroys the actor, `on_destroy` then runs within the shutdown grace period, as in Rivet's TypeScript runtime. Rivet engine 3.1.4 holds a destroy until the start finishes, so a destroy does not cut `on_migrate` short there. To apply several migration statements together, put them in `async with self.ctx.sql.transaction():`.

`on_before_action_response` runs for every run of an action: a client's call, and the runs of schedules and cron jobs. `args` is a tuple of the decoded arguments. What it returns is the output the client receives. `self.ctx.conn` and `self.ctx.scheduled_fire` are those of the action. An error it raises fails the action as an error from the action does, so a cron run records it as its error. Past its limit it fails with code `action_timed_out`. It does not run when the action raised.

```python
class Api(Actor):
    def on_before_action_response(self, name, args, output):
        return {"action": name, "data": output}
```

The actor keeps serving while `on_sleep` or `on_destroy` runs. Actions on connections that are still open, `on_disconnect` for each connection that closes, and `ctx.sql` all work until the actor stops. An action that is still running when the actor stops is cancelled, and its caller gets group `actor`, code `stopping`, as with Rivet's TypeScript runtime. A long action can watch `self.ctx.abort_signal`, which fires when the shutdown begins.

### Connections

A connection is a client attached to the actor: a WebSocket, or one HTTP action call, which opens a connection for the length of the call. A [plain HTTP request](#plain-http) and a [plain WebSocket](#plain-websockets) are connections too. Each connection goes through these hooks:

| Hook | When it runs | Time limit |
| --- | --- | --- |
| `on_before_connect(self, params)` | Before the connection exists. `params` is the decoded params the client sent, or `None`. Raise to refuse the connection. | `on_before_connect_timeout` |
| `on_connect(self, conn)` | Once the connection is in `ctx.conns`. Raise to refuse the connection. | `on_connect_timeout` |
| `on_subscribe(self, conn, event_name)` | When the connection subscribes to an event. Raise to refuse; Rivet then closes the connection. | `on_before_connect_timeout` |
| `on_disconnect(self, conn)` | When the connection closes for any reason: the client left, `conn.disconnect()` was called, or the actor is going to sleep or being destroyed. | `on_connect_timeout`, or none when sleep or destroy closed the connection |

Each hook runs as its own task, so a slow hook holds up no action and no other client. A hook that runs past its limit is cancelled and fails with group `actor`, code `callback_timed_out`.

A refused connection gets the error the hook raised. A WebSocket client receives an `Error` message, and the socket closes with code 1011 and a reason that starts with `{group}.{code}`. An HTTP call fails with the error's status, such as HTTP 400 for a `UserError`. An error from `on_disconnect` is only logged.

Inside an action, `self.ctx.conn` is the `Conn` that called it. `on_connect`, `on_subscribe` and `on_disconnect` see their connection as `self.ctx.conn` too, as in Rivet's TypeScript runtime. `on_before_connect` and `on_connect` also see the request the connection came with as `self.ctx.request`, a `Request` with `method`, `url`, `path`, `query` and `headers`, or `None` for a connection without one. An HTTP action call's request has the path `/action/{name}`. `self.ctx.conns` maps the id of each open connection to its `Conn`. A `Conn` has:

| Member | Description |
| --- | --- |
| `id` | The connection ID. A WebSocket client gets it as `connectionId` in `Init`. |
| `params` | The decoded params the client connected with, or `None`. |
| `hibernatable` | `True` for a WebSocket's connection when the actor has `can_hibernate_websocket` on. See [Hibernating WebSockets](#hibernating-websockets). |
| `send(event, *args)` | Sends `event` to this connection only. |
| `await disconnect(reason=None)` | Closes the connection. A WebSocket client gets `reason` as the close reason, and `on_disconnect` runs. A plain WebSocket closes with code 1000 and an empty reason. |

Two `Conn` objects for the same connection are equal. Rivet 3 keeps no state per connection, so keep per-connection data in a dict keyed by `conn.id`: add to it in `on_connect` and remove from it in `on_disconnect`.

### Events

`self.ctx.broadcast(event, *args)` sends `event` to every connection that subscribed to it. `conn.send(event, *args)` sends it to one connection. The client receives `args` as a list. Each argument must be a value an action can return.

A client subscribes to an event by name. Override `on_subscribe` to decide who may subscribe to what.

### Plain HTTP

Override `on_request(self, request)` to answer plain HTTP requests sent to `/gateway/{actor}/request/{path}`. It can be sync or async, and it returns a `Response`. Without it, requests get HTTP 404 with an empty body.

```python
from rivetkit import Actor, Response


class Files(Actor):
    async def on_request(self, request):
        if request.method == "PUT":
            body = await request.body()
            await self.ctx.sql.execute("INSERT INTO files VALUES (?, ?)", request.path, body)
            return Response(status=201)
        return Response(json={"path": request.path, "query": dict(request.query)})
```

A `Request` is read-only:

| Member | Description |
| --- | --- |
| `method` | The HTTP method. |
| `url` | The path and query, such as `/hello?x=1`. |
| `path` | The path after `/request`. It always starts with `/`. |
| `query` | The decoded query parameters, as a mapping. The last value wins for a repeated name. |
| `headers` | The headers, as a mapping whose names are compared without case. |
| `await body()` | The whole body, as `bytes`. |
| `await text()` | The body decoded as UTF-8. |
| `await json()` | The body parsed as JSON. |
| `stream()` | An async iterator of the body's chunks, as the client sends them. |
| `signal` | An `AbortSignal` that fires when the client goes away, when the actor starts to shut down, and when the request is finished. |

The body arrives as the client sends it, so `on_request` can start before the upload ends. As in Starlette, the body is read once:

- `body()`, `text()` and `json()` keep the body, so a later call returns it again, and `stream()` after them yields it in one chunk.
- `stream()` keeps nothing. After it began, another `stream()` or a `body()` raises `RuntimeError`.
- When the body ends early, because the client went away or the actor started to shut down, a read raises `rivetkit.ClientDisconnect`. `request.signal` has fired by then.
- The upload ends when `on_request` returns, whether or not it read the body. A read after that, such as from a streamed response body, raises `RuntimeError`.
- A `GET` or `HEAD` request has no body. Neither has the request of a WebSocket, nor `self.ctx.request` in the connection hooks.

`Response(body=b"", *, json=..., status=200, headers=None)` is the answer:

- `body` is `bytes`, a `str`, or an async iterable of `bytes` or `str`, such as an async generator. An async iterable is streamed as the actor produces it.
- `json=value` sends `value` as JSON instead of `body`. `json=None` sends JSON `null`.
- A `str` body gets `content-type: text/plain;charset=UTF-8`, as from a web `Response` in TypeScript, and a `json` body `application/json`, unless `headers` sets a content type.

Each request is a connection of its own. `on_before_connect` gets the JSON of the `x-rivet-conn-params` header as `params`, or `None`. `on_connect` runs before `on_request`, `self.ctx.conn` and `self.ctx.request` are set inside it, and the connection closes when the response is complete: for a streamed body, when the body ends. A refusing hook fails the request with its error.

`on_request` has the `action_timeout` limit and fails with code `action_timed_out` past it. A streamed body has no limit. Errors reach the client as they do from an action: a `UserError` as HTTP 400, anything else as HTTP 500 with group `rivetkit` and code `internal_error`. A result that is not a `Response` is a `TypeError`. When the client leaves during a streamed body, the runtime stops the body and closes it, so the `finally` block of an async generator runs. A body that raises ends the stream with an error and is logged.

Rivet's inspector answers each request whose path starts with `/inspector/` itself, so such a request never reaches `on_request`. Most inspector routes answer HTTP 401 without the actor's inspector token. The inspector's run action, `POST /inspector/action/{name}`, calls the action through a connection without params, so `on_before_connect`, `on_connect` and `on_disconnect` run for it, and a hook that refuses the connection fails the call with HTTP 500 and the hook's error. Rivet's TypeScript runtime runs the action without them. An admin tool of your own that calls actions with the client and an admin credential in `params` works the same with both runtimes.

Rivet keeps one value per header name. The gateway answers CORS preflights itself, so only `OPTIONS` requests that are not preflights reach `on_request`. It also adds CORS headers to a response that sets none.

### Plain WebSockets

Override `on_websocket(self, websocket)` to serve plain WebSockets opened at `/gateway/{actor}/websocket/{path}`. It runs for the life of the socket:

```python
from rivetkit import Actor


class Echo(Actor):
    async def on_websocket(self, websocket):
        async for message in websocket:
            await websocket.send(message)
```

A `WebSocket` has:

| Member | Description |
| --- | --- |
| `request` | The `Request` that opened the socket. `path` is the path after `/websocket`, and `signal` is `None`. |
| `restored` | `True` when the socket stayed open through the actor's sleep and `on_websocket` runs again. See [Hibernating WebSockets](#hibernating-websockets). |
| `await send(data)` | Sends a text message for a `str` and a binary one for `bytes`. Raises `WebSocketClosed` once the socket closed, by either side. |
| `await recv()` | The next message, `str` or `bytes`. Raises `WebSocketClosed`, with `code` and `reason`, once the socket closed. |
| `async for message in websocket` | Reads messages until the socket closes, then ends. |
| `await close(code=1000, reason="")` | Closes the socket. Later calls do nothing. |
| `close_code`, `close_reason` | The first close, by either side, or `None` while the socket is open. |

When `on_websocket` returns, the runtime closes the socket with code 1000 if it is still open. A `WebSocketClosed` it lets out of `send` or `recv` ends it the same way, without a log line. When it raises anything else, the runtime logs the error and closes the socket with code 1011 and the reason `{group}.{code}`, `rivetkit.internal_error` for an exception that is not a `RivetError`. Without `on_websocket`, a socket closes at once with code 1011 and reason `actor.not_configured`.

The actor's close code and reason reach the client. The client's do not reach the actor with Rivet engine 3.1.4: when the client closes the socket, the actor reads code 1001 and reason `gateway disconnected`, whatever the client sent.

Each socket is a connection of its own. The params come from the subprotocol `rivet_conn_params.{url-encoded JSON}`. The connection hooks run before `on_websocket`, and `self.ctx.conn` and `self.ctx.request` are set inside it. When the connection closes, the socket closes with code 1000: when the actor goes to sleep or is destroyed, or when `conn.disconnect()` is called. `conn.send` and `ctx.broadcast` do not reach a plain WebSocket. Send to it with `websocket.send`.

The handler holds the actor awake, and holds its shutdown, from the moment `recv` returns a message or the close until it calls `recv` again or returns. That matches Rivet's TypeScript runtime, which holds the actor while an async message listener runs. The handler holds nothing before its first `recv` and while it waits in `recv`, so a loop that only sends, such as a push loop, neither keeps the actor awake nor delays its shutdown. Its open connection still keeps the actor from going to sleep by itself, as any open connection does. Messages wait for `recv`, so none is lost while the handler is busy.

### Hibernating WebSockets

`ActorOptions(can_hibernate_websocket=True)` asks Rivet to keep WebSockets open while the actor sleeps, so that a message from the client wakes it. Rivet calls this feature beta. It covers both kinds of socket: the connections of `handle.connect()` and plain WebSockets.

Rivet engine 3.1.4 does not keep the sockets open, so leave the option off with it. Measured against that engine, with the option on:

- `conn.hibernatable` is `True` for a WebSocket's connection.
- When the actor sleeps, the engine closes the socket with code 1012 and reason `actor.stopped`. The client has to connect again, as it does without the option.
- `on_disconnect` does not run at sleep for the connection. It runs when the actor next wakes, after `on_wake`, which still finds the connection in `ctx.conns`. For a plain WebSocket, rivetkit-core logs two errors then.
- The actor does not sleep from idleness while a connection is open, with the option or without. Rivet's docs say that a hibernatable WebSocket does not count, but rivetkit-core counts every open connection. `ctx.sleep()` does put the actor to sleep.

The rest of this section describes an engine that keeps the sockets open. The SDK follows rivetkit-core there, and only tests on fakes cover it, because no such engine was available.

- At sleep, `on_disconnect` does not run for these connections. A plain WebSocket's handler that waits in `recv` is cancelled, and nothing is logged.
- When the actor wakes, `ctx.conns` holds the same connections with the same IDs. `on_before_connect` and `on_connect` do not run again.
- `on_websocket` runs again for each plain WebSocket, with `websocket.restored` set to `True`. `websocket.request` is the request that first opened the socket.

The actor instance does not survive sleep, so keep per-connection data in SQLite, keyed by `conn.id`, not in a dict. A connection that closes while the actor sleeps gets no `on_disconnect`. As Rivet's docs advise, delete its rows in `on_wake`:

```python
class Room(Actor):
    async def on_wake(self):
        rows = await self.ctx.sql.execute("SELECT conn_id FROM members")
        for row in rows:
            if row["conn_id"] not in self.ctx.conns:
                await self.ctx.sql.execute("DELETE FROM members WHERE conn_id = ?", row["conn_id"])
```

### Context

`self.ctx` describes the actor:

| Member | Description |
| --- | --- |
| `actor_id` | The actor ID. |
| `name` | The name the actor class is registered under. |
| `key` | The key segments, as a tuple of `str`. A number segment arrives as the string JavaScript writes for it, such as `"2"` for `2`, as in Rivet's TypeScript runtime. |
| `namespace` | The namespace the actor runs in. |
| `region` | The region the actor runs in. |
| `log` | A `logging.LoggerAdapter` that adds the actor's name, key and ID to each record, and the ray and trace IDs of the action or request that logs. See [Logging](#logging). |
| `fork_chain` | The forks behind the actor, oldest first. See [Forking](#forking). |
| `sql` | The actor's SQLite database. |
| `schedule` | Runs an action of the actor once, later. See [Schedules](#schedules). |
| `cron` | Runs an action of the actor again and again. See [Cron jobs](#cron-jobs). |
| `scheduled_fire` | The `ScheduledFireInfo` of the schedule that runs the current action. `None` outside an action and for a client's call. |
| `aborted` | `True` once the actor started to shut down, before `on_sleep` or `on_destroy` runs. |
| `abort_signal` | An `AbortSignal` that fires when the actor starts to shut down. See [Background work](#background-work). |
| `keep_awake(awaitable)` | Runs `awaitable` in the background and keeps the actor awake until it ends. Returns the running task. |
| `wait_until(awaitable)` | Runs `awaitable` in the background. Shutdown waits for it, but it does not keep the actor awake. |
| `conn` | The `Conn` that called the running action. `None` outside an action and in an action that a schedule runs. |
| `conns` | The open connections, as a read-only mapping of connection ID to `Conn`. |
| `broadcast(event, *args)` | Sends `event` to every connection subscribed to it. |
| `sleep()` | Asks Rivet to put the actor to sleep. `on_sleep` runs, and the next request wakes the actor. |
| `destroy()` | Asks Rivet to destroy the actor. `on_destroy` runs, then Rivet deletes the actor and its database. A later `getOrCreate` call creates a new, empty actor. |
| `stop_with_error(message)` | Stops the actor with an error. Rivet gets `message` as the error of the stop, `on_sleep` runs, and the actor goes to sleep. The next request wakes it. The action that makes the call still answers its caller. The actor record that Rivet engine 3.1.4 serves shows that the actor sleeps and does not show `message`. The call comes from Rivet's Rust SDK; the TypeScript SDK has none. |
| `client()` | A `Client` of the engine the actor runs on. See [Calling other actors](#calling-other-actors). |

### SQL

The SQLite database is the only durable storage. This SDK has no actor state and no KV store, because Rivet 3 deprecates both.

- `await self.ctx.sql.execute(sql, *params)` runs one statement with positional `?` parameters. A parameter is `None`, `bool`, `int`, `float`, `str`, `bytes`, `bytearray`, or `memoryview`.
- `await self.ctx.sql.execute(sql, {"title": title})` runs one statement with named parameters from one mapping. The SQL names a parameter `:title`, `@title`, or `$title`. Each name reads the key as written, such as `"$title"`, and otherwise the bare key `"title"`. A name that appears twice binds one value, and keys that the SQL does not use are ignored. Names inside string literals, quoted identifiers, and comments are not parameters, so `'mailto:joe'` binds nothing. `execute` raises `ValueError` when a name has no value, when the SQL has a `?` parameter, and when it has no named parameter. It raises `TypeError` when the mapping comes with other parameters.
- The result is a `SqlResult`, a sequence of rows. Each row is a `dict` of column name to value. `result.one()` returns the single row, and `columns`, `changes`, and `last_insert_row_id` describe the statement.
- `await self.ctx.sql.execute_script(sql)` runs every statement of `sql` in order and returns `None`. It takes no parameters. Inside a transaction, it runs in the transaction. Outside one, each statement commits on its own. `execute` still runs exactly one statement and refuses SQL that holds more.
- `async with self.ctx.sql.transaction():` runs the block in one transaction. The transaction commits when the block ends and rolls back when the block raises. `execute` and `execute_script` calls inside the block run in the transaction. Transactions do not nest.
- `self.ctx.sql.native_metrics()` returns a `SqliteNativeMetrics` snapshot of the SQLite engine under the database: the time its commits took in nanoseconds, in total as `total_ns` and by phase, `commit_count`, and the page counts of its cache and write buffer now. It returns `None` when the registry uses remote SQLite, or once the database closed. Log it after a query to inspect one actor's page cache, as Rivet's performance monitoring guide describes.

By default the database runs in the host process, and the engine keeps its pages. `Registry(sqlite="remote")` runs every actor's database in the engine instead, and each statement goes over the connection.

#### SQLite profiling

Rivet profiles every statement and transaction: it records Prometheus metrics by query fingerprint, and logs slow and sampled queries. `ActorOptions(sqlite_profiling=SqliteProfiling(...))` changes how, for one actor. Rivet calls these settings experimental. A setting left `None` keeps Rivet's default.

```python
from rivetkit import ActorOptions, SqliteProfiling, SqliteProfilingMetrics

profiling = SqliteProfiling(
    filter_queries=["SELECT value FROM items WHERE id = ?"],
    metrics=SqliteProfilingMetrics(duration_histogram=False, local_pages=True),
)
registry.register("store", Store, options=ActorOptions(sqlite_profiling=profiling))
```

| Setting | Default | Description |
| --- | --- | --- |
| `filter_queries`, `filter_query_fingerprints` | empty | The exact SQL, and the fingerprints, of the queries whose metrics Rivet records. Both empty records every query. They do not filter the logs. |
| `metrics` | see below | A `SqliteProfilingMetrics` of flags, one per metric family. |
| `duration_histogram_buckets` | 0.01, 0.1, 1 | The duration histogram's bounds in seconds: greater than zero and increasing. Every actor of a process that records the histogram must use the same bounds; `register` raises `ValueError` for other ones. |
| `max_tracked_statement_fingerprints`, `max_tracked_transaction_fingerprints`, `max_prometheus_series` | 512, 8, 25,000 | Limits per process. Queries past them are counted in `rivet_rivetkit_sqlite_fingerprint_overflow_total` and get no series. |
| `slow_operation_threshold` | 0.01 | A query slower than this many seconds, or this `timedelta`, is logged. |
| `baseline_sample_rate` | 0.001 | The share of the other queries logged, from 0 to 1. |
| `max_statements_per_transaction_trace`, `max_get_pages_requests_per_trace`, `max_transaction_name_bytes` | 32, 16, 128 | What one log line holds. The first is at most 32 and the second at most 16. |
| `max_diagnostic_events_per_minute`, `diagnostic_event_queue_capacity` | 120, 256 | Limits on the log events. |

`SqliteProfilingMetrics` has one flag per metric family. On by default: `duration`, `duration_histogram`, `outcomes`, `pages_fetched`, `worker_queue_depth`, `worker_inflight`, `coordinator_queue_depth`, `fingerprint_overflow`, and `event_dropped`. Off by default: `phase_duration_histogram`, `get_pages_round_trips_histogram`, `transaction_statement_count_histogram`, `local_pages`, `local_bytes`, `get_pages_duration_histogram`, `get_pages_pages_histogram`, `get_pages_response_bytes_histogram`, and `get_pages_missing_pages`. With `duration_histogram=False`, the counters `rivet_rivetkit_sqlite_operations_total` and `rivet_rivetkit_sqlite_duration_seconds_total` take the histogram's place. A family that is off allocates no series. Rivet's `docs/actors/content/docs/actors/sqlite-profiling.mdx` describes each family and the queries to run on them.

`RIVETKIT_SQLITE_PROFILING`, a JSON object with `filterQueries` and `filterQueryFingerprints`, replaces both filters for every actor of the process. `{}` selects every query.

### Schedules

`self.ctx.schedule` runs an action of the actor once, later. Rivet keeps each schedule in the actor's SQLite database, so it survives sleep and restarts. The actor can sleep while it waits, and Rivet wakes it when the schedule is due.

```python
class Reminders(Actor):
    @action
    async def remind(self, delay, text):
        return await self.ctx.schedule.after(delay, "send_reminder", text)

    @action
    def send_reminder(self, text):
        self.ctx.broadcast("reminder", text)
```

| Method | Description |
| --- | --- |
| `await schedule.after(delay, action, *args)` | Runs `action` with `args` once, `delay` from now. Returns the schedule ID. |
| `await schedule.at(when, action, *args)` | Runs `action` with `args` once at `when`, a Unix time in seconds or a `datetime` with a timezone. Returns the schedule ID. |
| `await schedule.get(id)` | The pending schedule as a `ScheduledEventInfo`, or `None` once it ran or was cancelled. |
| `await schedule.list()` | Every pending schedule. |
| `await schedule.cancel(id)` | Cancels the schedule. Returns `False` when no pending schedule has the ID. |

In the actor API, a duration is a number of seconds or a `datetime.timedelta`. A point in time you pass is a Unix time in seconds, as `time.time()` returns it, or a `datetime` with a timezone, and one the SDK returns is Unix seconds. Rivet's TypeScript documentation uses milliseconds for both. A delay that is negative or not finite raises `ValueError`, and so does a time that is not finite or a `datetime` without a timezone, whose instant is ambiguous. The arguments must be values an action can return. Rivet does not check that the action exists when you schedule it.

A `ScheduledEventInfo` has the `id`, the `action`, the decoded `args` and `run_at`, the time the schedule is due.

An actor keeps at most 1,000 pending schedules and cron jobs together, unless its `max_schedules` option says otherwise. See [Options](#options).

A scheduled action is an ordinary action, and clients can call it too. It has the same `action_timeout`. A run that fails is not retried, so a one-shot schedule is done after its one attempt.

While a schedule runs the action, `self.ctx.scheduled_fire` is a `ScheduledFireInfo`. For a client's call it is `None`. Rivet's TypeScript SDK also passes this object to the action as an extra argument. This SDK does not, so the action gets exactly the arguments that were scheduled.

| Field | Description |
| --- | --- |
| `kind` | `"at"` for a one-shot schedule. `"cron"` or `"every"` for a cron job. |
| `id` | The schedule ID. |
| `name` | The cron job's name. `None` for a one-shot schedule. |
| `scheduled_at` | When the run was due, in Unix seconds. |
| `fired_at` | When the run started, in Unix seconds. |

### Cron jobs

`self.ctx.cron` runs an action of the actor again and again, on a cron expression or at a fixed interval. Each job has a name that is unique in the actor. Set jobs in `on_create`, which runs once.

```python
class Reports(Actor):
    async def on_create(self, input):
        await self.ctx.cron.set("daily", "0 9 * * *", "report", timezone="Europe/Berlin")
        await self.ctx.cron.every("cleanup", 3600, "cleanup", args=[7])
```

| Method | Description |
| --- | --- |
| `await cron.set(name, expression, action, *, args=(), timezone=None, max_history=None)` | Runs `action` with `args` on a five-field cron expression in `timezone`. The default timezone is UTC. |
| `await cron.every(name, interval, action, *, args=(), max_history=None)` | Runs `action` with `args` every `interval`. The minimum interval is 5 seconds. |
| `await cron.get(name)` | The job as a `CronJobInfo`, or `None`. |
| `await cron.list()` | Every job. |
| `await cron.delete(name)` | Deletes the job and its history. Returns `False` when there is no such job. |
| `await cron.history(name, limit=None)` | The job's last runs as `CronFire` objects, newest first. `limit` is 20 by default and 1,000 at most. |

Calling `set` or `every` with an existing name updates the job. A new expression, timezone or interval gives the job a new next run. A change to only the action, the arguments or `max_history` keeps the next run. Each run of an `every` job is due one interval after the previous run was due.

A `CronJobInfo` has `name`, `kind`, `action`, the decoded `args`, `next_run_at`, `last_run_at` and `max_history`. A job of kind `cron` also has `expression` and `timezone`, and a job of kind `every` has `interval`, in seconds. The fields of the other kind are `None`.

A `CronFire` has `action`, `scheduled_at`, `fired_at`, `finished_at`, `result` and `error`. `result` is `"running"`, `"ok"`, `"error"` or `"skipped"`. A run is skipped when the previous run is still going. `error` is the `RivetError` that a failed run raised. It is a `UserError` for group `user`. Each job keeps its last 100 runs. Pass `max_history` to keep up to 1,000 runs, or `0` to keep none.

A failed run is not retried. The job runs again at its next time. A job is deleted when its action no longer exists, for example after you rename the action. An interval that is not a finite number greater than zero raises `ValueError`. Rivet checks the rest, such as the names, the expressions, the timezones and the 5 second minimum, and raises a `RivetError` of group `schedule`.

### Background work

`self.ctx.keep_awake(awaitable)` and `self.ctx.wait_until(awaitable)` run work in the background. The action or hook that starts the work does not wait for it.

| | `keep_awake(awaitable)` | `wait_until(awaitable)` |
| --- | --- | --- |
| Keeps the actor from going to sleep | Yes | No |
| Shutdown waits for it | Yes, until the grace period ends | Yes, until the grace period ends |
| Returns | The running task | `None` |
| Use for | Work the actor must stay up for | Best-effort work, such as a final write |

A coroutine becomes a new task. Await the task that `keep_awake` returns to get the result. Work that raises is logged with its traceback. Work that still runs when the actor stops is cancelled. Wrapping a loop that never ends in `keep_awake` keeps the actor awake until it is destroyed.

`self.ctx.abort_signal` fires when the actor starts to shut down, before `on_sleep` or `on_destroy` runs. `abort_signal.aborted` is `True` from then on, as `ctx.aborted` is. `await abort_signal.wait()` returns once shutdown started.

For work that need not survive a sleep, such as a tick loop, start a task in `on_wake`. The task stops when the abort signal fires, and `on_sleep` waits for it. Such a task does not keep the actor awake.

```python
import asyncio


class Ticker(Actor):
    async def on_wake(self):
        self.ticker = asyncio.create_task(self._tick())

    async def _tick(self):
        while not self.ctx.aborted:
            self.ctx.broadcast("tick")
            try:
                await asyncio.wait_for(self.ctx.abort_signal.wait(), timeout=1)
            except asyncio.TimeoutError:
                pass

    async def on_sleep(self):
        await self.ticker
```

### Errors

- Raise `UserError(message, code="...", metadata=...)` to send an error to the client. The client gets HTTP 400 with group `user`, the code, the message, and the metadata.
- Any other exception from an action reaches the client as HTTP 500 with group `rivetkit`, code `internal_error` and the message `An internal error occurred`, as from a TypeScript actor, and the runtime logs its traceback. An exception from a connection hook reaches the client the same way, also over a connection's WebSocket, where Rivet's TypeScript runtime sends the exception's text.
- `RivetError(group, code, message, metadata=...)` is a structured error. Errors from Rivet arrive as `RivetError`. Metadata must be JSON-serializable.
- When an action runs past `action_timeout`, the client gets HTTP 408 with code `action_timed_out`. An async action is also cancelled.
- `rivetkit.client` raises the error an actor sent as `RivetError`, or as `UserError` for group `user`, so `except UserError` catches it on the client as it does in the actor.

### Options

Pass `ActorOptions` when you register an actor. Every duration must be finite and greater than zero. An option keeps the value you gave, `float` or `timedelta`, and the defaults below are in seconds.

```python
from rivetkit import ActorOptions

registry.register("room", Room, options=ActorOptions(sleep_timeout=300, action_timeout=10))
```

| Option | Default | Description |
| --- | --- | --- |
| `sleep_timeout` | Rivet's default, 30 | Idle time before the actor starts to sleep. |
| `sleep_grace_period` | Rivet's default, 15 | The whole shutdown window for sleep and destroy. |
| `on_migrate_timeout` | 30 | Time limit for `on_migrate`. |
| `action_timeout` | 60 | Time limit for one action, and on its own for `on_before_action_response`. |
| `on_before_connect_timeout` | 5 | Time limit for `on_before_connect` and for `on_subscribe`. |
| `on_connect_timeout` | 5 | Time limit for `on_connect` and for `on_disconnect`, except an `on_disconnect` at sleep or destroy. Rivet also gives a WebSocket this long to connect, both connection hooks included. |
| `max_schedules` | 1000 | The most schedules the actor keeps pending, one-shot schedules and cron jobs together. Adding one more raises a `RivetError` of group `schedule` with code `max_schedules_exceeded`. Setting a cron job again under its name does not count. It must be a whole number from 0 to 4,294,967,295. |
| `can_hibernate_websocket` | `False` | Asks Rivet to keep WebSockets open while the actor sleeps. Rivet engine 3.1.4 does not. See [Hibernating WebSockets](#hibernating-websockets). |
| `name` | `None` | The name Rivet's dashboard shows for the actor. Without it, the dashboard shows the name the actor is registered under. |
| `icon` | `None` | The icon Rivet's dashboard shows for the actor: an emoji, such as `"💬"`, or a [FontAwesome](https://fontawesome.com/search) icon name without the `fa` prefix, such as `"comments"`. |
| `inspector_tabs` | `()` | Tabs of the actor's own in Rivet's inspector, a sequence of `InspectorTab`. See below. |
| `hidden_inspector_tabs` | empty | Built-in inspector tabs to hide, by id: `database`, `schedules`, `connections`, `console`, `state`, `queue` or `workflow`. |
| `trace_sample_rate` | `None` | The share of the actor's traces Rivet records, from 0 to 1. `None` follows the process's sampler. See [Tracing](#tracing). |
| `action_trace_sample_rates` | empty | The sample rate of an action's traces, and of its scheduled runs, by action name, in place of `trace_sample_rate`. A name that is no action of the class raises `ValueError` at `register`. |
| `sqlite_profiling` | `None` | How Rivet profiles the actor's SQL. See [SQLite profiling](#sqlite-profiling). |

`InspectorTab(id, label, source, icon=None)` is a tab of the actor's own in Rivet's inspector. The inspector shows the page in directory `source`, from its `index.html`. `id` holds letters, digits, `_` and `-`, and is not a built-in tab's. `icon` names an icon the dashboard knows; without one, or with an unknown one, it shows a plain icon. `register` takes a relative `source` from the working directory, and raises `ValueError` unless it is a directory other than the filesystem root. Rivet serves the files at the actor's `/inspector/custom-tabs/{id}/` without the inspector token, so put nothing secret there.

```python
from rivetkit import ActorOptions, InspectorTab

options = ActorOptions(
    inspector_tabs=[InspectorTab("stats", "Stats", "inspector/stats", icon="chart")],
    hidden_inspector_tabs={"console"},
)
```

`name` and `icon` must be strings that are not empty. The host sends both to Rivet when it connects. Rivet engine 3.1.4 keeps the name the actor is registered under and drops `name` and `icon`: its `GET /actors/names` lists each actor name with empty metadata. Rivet's inspector, which the dashboard opens for an actor, lists its actions by the names clients call.

### Registry

`Registry(...)` takes the connection settings in code. Each one left out falls back to its environment variable. See [Running in production](#running-in-production).

```python
registry = Registry(endpoint="https://rivet.example.com", token=token, pool_name="workers", version=42)
```

| Setting | Variable | Default |
| --- | --- | --- |
| `endpoint` | `RIVET_ENGINE`, then `RIVET_ENDPOINT` | A local engine, outside production |
| `token` | `RIVET_TOKEN` | `default` for an engine on this machine, else none |
| `namespace` | `RIVET_NAMESPACE` | `default` |
| `pool_name` | `RIVET_POOL` | `default` |
| `version` | `RIVET_NODE_VERSION`, then `RIVET_ENVOY_VERSION` | 1 |
| `start_engine` | `RIVET_RUN_ENGINE=1` | `False` |
| `engine_host` | `RIVET_RUN_ENGINE_HOST` | `127.0.0.1` |
| `engine_port` | `RIVET_RUN_ENGINE_PORT` | 6420 |
| `start_services` | `RIVET_RUN_SERVICES` | See [Running in production](#running-in-production) |

`max_incoming_message_size` and `max_outgoing_message_size` cap, in bytes, each message to and from every actor of the registry: action arguments and results, over HTTP or a connection, and a connection's events. Core does not cap a plain HTTP body to `on_request`. The defaults are 65,536 and 1,048,576, as in TypeScript. A larger message fails with the `RivetError` `message.incoming_too_long` or `message.outgoing_too_long`. Each must be a whole number from 0 to 4,294,967,295.

`sqlite="remote"` runs the SQLite database of every actor of the registry in the engine instead of the host process. See [SQL](#sql).

`log_level` sets the level of the log lines. See [Logging](#logging).

The registry reads the variables when it starts serving, so a variable set before that counts. A setting of the wrong type raises at once. A conflict, such as a namespace both in the endpoint URL and in `namespace`, or `start_engine` with an endpoint, raises `ValueError` when the registry starts serving.

- `Registry.register(name, cls, options=ActorOptions())` hosts an actor class. It raises at once when the class or the options are invalid.
- `Registry.start()` serves the actors until the process gets SIGINT or SIGTERM, then ends the process with that signal. It blocks. It sets up logging before it serves and exports the queued spans after. See [Running in production](#running-in-production).
- `await Registry.serve()` serves on an event loop that is already running, until `Registry.shutdown()`. It then returns once the actors stopped, or once the shutdown grace period ended. Cancelling the task that runs it shuts the registry down the same way before the cancellation goes on, so actors still sleep. It raises how serving failed when serving ends before it returns. A failure after the cancellation, or after the grace period, is logged instead. A registry serves once, so a second `serve()` raises `RuntimeError`.
- `await Registry.wait_ready()` returns once the registry joined the engine, so the engine routes to its actors. It waits while the registry has not started to serve, and raises `RuntimeError` when serving ends first.
- `Registry.active_actor_count()` returns how many actors the process hosts now, and 0 while it does not serve.
- `Registry.on_active_actor_count_change(callback)` calls `callback` with that count, and again whenever it changes, while the registry serves. Rapid changes can coalesce. The last call, with 0, comes before `serve()` returns. The calls run on the event loop that serves. A callback that raises is logged. It returns a function that removes the callback. Use it, for example, to protect a task from scale-in while it hosts actors:

	```python
	registry.on_active_actor_count_change(lambda count: set_task_protection(count > 0))
	```
- `Registry.health()` and `Registry.prometheus_metrics()` return a `Response` for a health route and a metrics route. See [Health and metrics](#health-and-metrics).

### Client

`rivetkit.client.Client` calls actors through the gateway. Use it with `async with`, or call `await client.close()` when you are done. A client, its handles and its connections belong to the event loop that runs them, so use one client per event loop.

```python
from rivetkit.client import Client

async with Client("http://127.0.0.1:6420") as client:
    counter = client.get_or_create("counter", ["my-counter"], create_with_input={"start": 10})
    count = await counter.increment(5)
```

`Client(endpoint=None, *, token=None, namespace=None, pool_name=None, headers=None, encoding="cbor", disable_metadata_lookup=False, retry_budget=None, max_input_size=4096, skip_ready_wait=False)`:

| Argument | Description |
| --- | --- |
| `endpoint` | The engine URL. It can carry the namespace and token as `https://namespace:token@host`. Without one, `RIVET_ENGINE`, then `RIVET_ENDPOINT`, then `http://localhost:6420` with a `FutureWarning`, as in the TypeScript client. |
| `token` | The token, or a function that returns one. Without one, `RIVET_TOKEN`, then `default` for an engine on this machine. See [Tokens](#tokens). |
| `namespace` | The namespace. Without one, `RIVET_NAMESPACE`, then `default`. |
| `pool_name` | The pool that new actors run in. Without one, `RIVET_POOL`, then `default`. |
| `headers` | Headers sent with every request. They replace a request's own header of the same name, except its `traceparent`, `tracestate` and `x-rivet-ray-id`. A `traceparent` or `tracestate` here is never sent. |
| `encoding` | The wire encoding, `"cbor"` or `"json"`. |
| `disable_metadata_lookup` | Skips the first request to the engine's `/metadata`, which can name another endpoint, namespace and token for clients. Without it, the first call waits until the engine answers that request, which is asked again after 0.5 s, doubling up to 15 s. |
| `retry_budget` | A `RetryBudget(percent=10, max_tokens=100)`, the default, that bounds retries of refused calls: each call adds `percent / 100` of a retry, up to `max_tokens`, and each retry spends one. |
| `max_input_size` | The largest `create_with_input` of a `get_or_create` handle, in bytes of CBOR. The gateway request carries it in its URL. A larger one raises `ValueError`. |
| `skip_ready_wait` | Asks the gateway to forward each request as soon as it finds the actor, instead of holding it until the actor is ready, so a health check reaches `on_request` while the actor starts or is in its sleep grace period. A call's own `skip_ready_wait` replaces it. Rivet engine 3.1.4 accepts the flag but does not act on it yet. |

A handle names one actor. Getting a handle sends no request; each call on it is a request of its own. A key is a list of strings, and a single string is a one-part key. Without a key, a handle names the actor of the empty key.

| Method | Description |
| --- | --- |
| `client.get(name, key=(), *, params=None)` | The existing actor. A call fails with code `not_found` when there is none. |
| `client.get_or_create(name, key=(), *, params=None, create_with_input=None, create_in_region=None, pool_name=None)` | The actor, created on the first call when there is none. `on_create` then gets `create_with_input`. |
| `client.get_for_id(name, actor_id, *, params=None)` | The actor with this ID. |
| `await client.create(name, key=(), *, params=None, input=None, region=None, pool_name=None)` | Creates the actor now and returns a handle by ID. Fails when the key is taken. |
| `await client.fork(name, actor_id, *, key=None, input=None, params=None)` | Forks the actor with this ID into a new actor and returns a handle to it by ID. See [Forking](#forking). |
| `await handle.action(name, *args, skip_ready_wait=None)` | Calls an action and returns its output. `await handle.increment(5)` is the same as `await handle.action("increment", 5)`. An action named `destroy` returns once the engine no longer lists the actor, or after 1 s, so the next call does not reach the actor it destroyed. |
| `await handle.resolve()` | The actor ID. A `get_or_create` handle creates the actor when there is none. |
| `handle.connect(*, params=None, skip_ready_wait=None)` | Opens a connection. Call it inside a running event loop. `params`, unless `None`, replace the handle's params for this connection. |
| `await handle.fetch(path="/", *, method="GET", headers=None, body=None, skip_ready_wait=None)` | Sends a plain HTTP request to `on_request` and returns the `Response`, whatever its status. A query in `path` reaches the actor. |
| `async with handle.stream(path="/", *, method="GET", headers=None, body=None, skip_ready_wait=None) as response` | Sends a plain HTTP request as `fetch` does, and yields the `Response` once its head arrives. `response.body` is an async iterator of the body's bytes as they arrive. Leaving the block releases the response. |
| `await handle.websocket(path="/", *, protocols=(), skip_ready_wait=None)` | Opens a plain WebSocket to `on_websocket` and returns an `ActorWebSocket`. `protocols` go after Rivet's own subprotocols. |
| `await handle.gateway_url()` | The actor's URL on the gateway, with its routing and the token, for other HTTP and WebSocket clients. |
| `await handle.issue_token(*, permissions=None, subject=None, expires_in=None)` | Has Rivet issue a token scoped to this actor. See [Tokens](#tokens). |

A call that never reached a running actor is sent again, as the TypeScript client sends it:

- An action is sent up to 5 times, 25 to 200 ms apart, while its actor restarts, while it moves in from Rivet 2, or while the gateway refuses it, such as with `guard.service_unavailable`. It waits at least the `retry_after_ms` that a refusal carries in its metadata. An action named `destroy` is not sent again.
- A call on a `get` or `get_or_create` handle, `fetch` included, is sent again every 100 ms while the actor is starting, stopping or gone, or did not start in time without a reason on its record: up to 24 times for `get` and 60 for `get_or_create`, which creates a destroyed actor again. A handle by ID sends once.
- `create`, `get_or_create`'s `resolve` and `fork` are sent again when Rivet refused them before it did anything, such as a fork while an engine upgrade rolls out, after the hint Rivet gave.

The retry budget bounds all of them. When it is spent, the refusal is raised.

`params` reach `on_before_connect` and `conn.params`. An action and `fetch` send them in the `x-rivet-conn-params` header, and `websocket` and a connection in a subprotocol. `params` can also be a function, plain or coroutine, that returns them. It is called for each call, and for each attempt of a connection to open, so it can hand out a fresh session each time. When it raises, the call raises `RivetError` with code `client.get_params_failed`, and a connection reports that error and tries again.

#### Tokens

`token` can be a function, plain or coroutine, that takes the keyword argument `force_refresh` and returns a token. The client calls it when it first needs a token. It calls it again when the token is a JWT with less than 5 s left before its `exp`, and with `force_refresh=True` when Rivet refuses the token with `auth.invalid_token` or `auth.token_expired`. Concurrent calls share one call of the function. After such a refusal:

- A request that only reads, a `GET` or `HEAD`, is sent again with the new token. A `fetch` on a `get_or_create` handle is not, because it may create the actor.
- Any other request raises the refusal, because it may have done something. The next call carries the new token.
- A connection tries once more with the new token, then stops. A plain WebSocket closes, and the next call carries the new token.

A token given as a string is never renewed. With a function, the `clientToken` of the `/metadata` answer is ignored.

`await client.issue_token(grants, *, subject=None, expires_in=None)` has Rivet issue a token of the client's namespace and returns an `IssuedToken` with `token`, `issued_at` and `expires_at`. Each `TokenGrant(resource, operations, target=None)` allows `operations`, such as `"read"`, on `resource`, such as `"actor_gateway"`, for the resource with ID `target`, or for all of them. `subject` names whom the token is for, and `expires_in` is its lifetime in seconds; without it, the engine's default. The client's own token must be allowed to issue tokens, as the admin token is, so call it on a backend and hand the issued token to a browser or another client.

`await handle.issue_token(*, permissions=None, subject=None, expires_in=None)` issues a token for one actor. `permissions` maps resources to operations, such as `{"actor_gateway": ["read", "update"]}`, each scoped to this actor. Without it, the token can read through the gateway only.

`fetch` reads the whole body before it returns, so `response.body` is `bytes`, with `text()` and `json()`. It raises `HttpRequestError` only when no response arrives. To read a body as the actor sends it, use `stream`:

```python
async with counter.stream("/events") as response:
    async for chunk in response.body:
        print(chunk.decode())
```

Reading a streamed body raises `HttpRequestError` when the rest of it does not arrive. `stream` is sent again on the same conditions as `fetch`. An `ActorWebSocket` has `send`, `recv`, `async for`, `close`, `close_code` and `close_reason`, as an actor's `WebSocket` has, and `async with` closes it. Its `send` does nothing once the socket closed. `recv` raises `rivetkit.WebSocketClosed` with the actor's close code and reason.

`gateway_url()` returns a URL such as `http://127.0.0.1:6420/gateway/counter?rvt-namespace=default&rvt-method=getOrCreate&...&rvt-token=default`, or `http://127.0.0.1:6420/gateway/{actor_id}@{token}?rvt-namespace=default` for a handle by ID. Add `/request/{path}` or `/websocket/{path}` to the URL's path, before its query. The URL holds the token.

A connection is a WebSocket that carries actions and receives events. `handle.connect()` returns it at once and opens it in the background:

```python
async with counter.connect() as conn:
    off = conn.on("message", lambda name, text: print(name, text))
    await conn.post("hello")
    off()
```

| Member | Description |
| --- | --- |
| `await conn.action(name, *args)` | Calls an action over the connection. `await conn.post("hello")` is the same as `await conn.action("post", "hello")`. |
| `conn.on(event, callback)` | Calls `callback` with the arguments of each `event`, positionally. Returns a function that stops it. |
| `conn.once(event, callback)` | Calls `callback` for the next `event` only. Returns a function that cancels it. |
| `conn.on_open(callback)`, `conn.on_close(callback)` | Called each time the connection opens, and each time an open connection closes. An `on_open` callback registered while the connection is open is also called soon after. |
| `conn.on_error(callback)` | Called with each `RivetError` that belongs to no action: a failed attempt to connect, an error the actor sent for the connection, such as a refusal from `on_before_connect`, or the error that stopped the connection. |
| `conn.on_status_change(callback)` | Called with each new `ConnectionStatus`: `CONNECTING`, `CONNECTED`, `DISCONNECTED` between attempts, or `IDLE` once stopped or closed. |
| `conn.status` | The current `ConnectionStatus`. A new connection is `CONNECTING`. |
| `await conn.wait_open()` | Returns once the connection is open, at once if it is. Raises the error that stopped the connection, or `ActorConnDisposed` after `close()`, instead of waiting for an open that cannot come. |
| `conn.actor_id`, `conn.connection_id` | The actor's ID and the connection's ID from the actor's `Init`, or `None` before it. A connection by ID knows its actor's ID from the start. |
| `await conn.close()` | Closes the connection: the status becomes `IDLE` and pending actions raise `ActorConnDisposed`. `async with` calls it on exit. |

Each `on_*` method returns a function that removes the callback. A callback can be a plain function or a coroutine function, which runs as its own task.

The connection reconnects by itself, as the TypeScript client does. An attempt waits up to 20 s for the actor's `Init`. An open connection that drops is reopened at once. A failed attempt is made again after 0.25 s, doubling up to 30 s, and after at least the `retry_after_ms` that Rivet's close reason carried. Each new connection subscribes to its events again.

It stops for good when the actor is destroyed, when Rivet refuses the token with `auth.forbidden`, `auth.invalid_token` or `auth.token_expired`, and when an attempt fails with an error that the next attempt would meet again: a refusal from `on_before_connect`, or an actor that a `get_for_id` or `get` handle does not find. Attempts that were interrupted, timed out, or met an actor that is restarting are made again, and so is the attempt of a `get` or `get_or_create` handle whose actor is starting, stopping or was replaced, because the key may resolve to a running actor next time. A stopped connection's status is `IDLE`, and its actions raise the error that stopped it.

An action waits while the connection opens or reconnects. Each failure fails the actions still pending, because their answers can no longer arrive; an action that was sent may still have run. Only an attempt that timed out, or that found the actor of a key not running yet, leaves its actions for the next attempt. An `Error` message the actor sends for the whole connection fails the pending actions too. To give up on an action, cancel it, for example with `asyncio.wait_for`. An action not yet sent is then never sent.

Errors:

| Error | When |
| --- | --- |
| `RivetError`, `UserError` | Rivet or the actor sent an error. |
| `HttpRequestError` | A request got no answer, or an answer the client could not read. The network library's exception is the `__cause__`. |
| `ActorConnDisposed` | An action on a connection after `close()`, or one still pending when it ran. |
| `ActorClientError` | The base of the two above. A call on a closed client raises it too. |

A connection that closed with a reason such as `actor.destroyed#...` fails its actions with a `RivetError` of that group and code, and one that closed without such a reason with an `ActorClientError`. When an action, a `fetch` by key, or a connection that knows its actor's ID fails because the actor did not start in time, with `guard.actor_ready_timeout` or `guard.actor_runner_failed`, the error's message and its metadata `details` carry why the actor failed to start, as Rivet recorded it, and the call is not sent again. Rivet engine 3.1.4 reports a late actor as `guard.request_timeout` instead, which has no such record.

### Calling other actors

`self.ctx.client()` returns a `Client` of the engine the actor runs on, with the endpoint, token, namespace and pool that the registry uses. Each call returns the same client, and the client closes when the actor stops.

```python
class Teller(Actor):
    @action
    async def deposit(self, account, amount):
        ledger = self.ctx.client().get_or_create("ledger", [account])
        return await ledger.add(amount)
```

An error the other actor raises arrives as a `RivetError` or `UserError`. When the action does not catch a `UserError`, the original caller gets the same code, message and metadata.

A call made in an action or a plain HTTP request continues its trace, as in Rivet's TypeScript runtime. An action call sends the ray ID the caller came with as `x-rivet-ray-id`, and while [tracing](#tracing) records it, gets a span of its own, named `{actor}/{action}` under the caller's span, and sends that span as `traceparent` and `tracestate`. The span records whether the call failed. `fetch` and `stream` send the caller's ray ID and span, but a header you pass wins: your `traceparent` or `tracestate` keeps both out. A call made elsewhere, such as in `on_wake` or from a client outside any actor, sends the OpenTelemetry span active where it is made and the ray ID in OpenTelemetry baggage, when there are any. See [Spans of your own code](#spans-of-your-own-code).

### Forking

A fork is a new actor that starts with everything another actor had saved: its SQLite database, and with it the schedules and cron jobs that Rivet keeps there. The fork gets its own ID and key, starts at once, and then runs on its own. Writes to one actor never reach the other. Both actors run the copied schedules and cron jobs, unless the fork's `on_fork` cancels them.

```python
from rivetkit import Actor


class Document(Actor):
    async def on_fork(self, fork):
        for event in await self.ctx.schedule.list():
            await self.ctx.schedule.cancel(event.id)
        await self.ctx.sql.execute("UPDATE document SET title = ?", fork.input["title"])
```

Fork an actor by its ID from a client:

```python
copy = await client.fork("document", source_id, key=["doc-2"], input={"title": "Copy"})
```

`await client.fork(name, actor_id, *, key=None, input=None, params=None)` returns a handle by ID to the new actor, which has the source's name. `key` takes what `create` takes. Leave it out for a keyless actor. `input` reaches `on_fork` as `fork.input`, and `params` are the connection params of the returned handle. An error from Rivet raises a `RivetError`. When the copy takes longer than 30 seconds, the call fails with code `fork_pending` and the new actor's ID in `metadata["actor_id"]`, and the copy goes on.

The source must have started at least once. Rivet starts an actor shortly after `create`, or `resolve()` on a `get_or_create` handle, makes it, and refuses a fork that arrives before that first start with code `fork_failed`, making nothing. To fork an actor you just made, call an action on it first. The call returns only once the actor has started.

An actor forks itself, or another actor, through its own client. To fork itself, pass its own name and ID:

```python
class Agent(Actor):
    @action
    async def branch(self, label):
        copy = await self.ctx.client().fork(self.ctx.name, self.ctx.actor_id, input=label)
        return await copy.resolve()
```

`on_fork(self, fork)` runs once, at the first start of a fork, after `on_migrate` and before `on_wake`. `on_create` does not run for a fork. `on_fork` has 5 seconds, Rivet's limit on the native runtime. When it raises or runs past its limit, the start fails, and `on_fork` runs again at the next start. `client.fork` does not wait for that first start, so it returns a handle all the same. A call that waits on the failing start fails with group `guard`, code `actor_stopped_while_waiting`, and the next call starts the fork again. Rivet keeps the SQL writes of `on_fork` only when the start succeeds. A class without `on_fork` starts as usual on a fork.

A `Fork` has:

| Field | Description |
| --- | --- |
| `actor_id` | The source actor's ID. |
| `key` | The source actor's key, a tuple like `ctx.key`. |
| `forked_at` | When the fork was made, in Unix seconds. |
| `input` | The decoded `input` of the fork call, or `None`. It comes from the caller, so check it like any client input. |

`self.ctx.fork_chain` lists the forks behind an actor, oldest first, as `ForkLink` objects with `actor_id`, `key` and `forked_at`. It is empty for an actor that was never forked, and its last link names the actor this one was forked from. In `on_fork` it already ends with the fork that runs the hook.

A fork is not idempotent: each call makes a new actor. Give the fork a key when a retry must not make a second copy, because a key that is taken raises a `RivetError` with code `duplicate_key`. Rivet's `docs/actors/fork.mdx` describes the permissions a token needs and the limits, such as at most 16 forks behind one actor.

### Testing

`rivetkit.testing.serve(registry)` serves a registry inside a test. It starts serving on the running event loop, waits until the registry joined the engine, and yields a `Client`. When the block ends, it closes the client, shuts the registry down and waits until it stopped.

```python
import asyncio
import uuid

from rivetkit import Registry
from rivetkit.testing import serve


def test_increment():
    registry = Registry()
    registry.register("counter", Counter)

    async def main():
        async with serve(registry) as client:
            return await client.get_or_create("counter", [uuid.uuid4().hex]).increment(5)

    assert asyncio.run(main()) == 5
```

A registry serves once, so each `serve` block needs a registry of its own.

`serve` always starts a local engine, or reuses the one on the registry's engine port, as the Rust SDK's test helper does. It ignores the endpoint, token, namespace and pool settings and their variables, such as `RIVET_ENDPOINT`, so a test never joins a remote engine. Each block joins a pool of its own, so registries served at once, for example by parallel test processes, never get each other's actors.

The local engine keeps its actors between runs, in `RIVETKIT_STORAGE_PATH`. An actor lives in the pool of the block that created it, and that pool has no host after the block ends. Give each test's actors keys no earlier run used, such as `uuid.uuid4().hex`, as above.

Like TypeScript's `setupTest`, `serve` sets `_RIVET_TEST_INSPECTOR_TOKEN` to `token` unless it is set. Rivet's inspector routes then accept `authorization: Bearer token`.

## Running in production

A host is a node: a long-running process that connects out to Rivet and runs the actors Rivet assigns to it. Actor traffic comes over that connection, so the host needs no public URL and no inbound port.

These environment variables connect the host to Rivet. Rivet's `docs/general/content/environment-variables.mdx` describes them. A setting given to `Registry(...)` wins over its variable. See [Registry](#registry).

| Variable | Description |
| --- | --- |
| `RIVET_ENDPOINT` | The URL of Rivet. It can hold the namespace and the token, as in `https://my-namespace:<rivet-token>@rivet.example.com`. `RIVET_ENGINE` wins over it. Without either, the host starts a local engine, outside production. |
| `RIVET_TOKEN` | The token, when the URL does not hold it. |
| `RIVET_NAMESPACE` | The namespace, when the URL does not hold it. The default is `default`. |
| `RIVET_POOL` | The node pool to join. The default is `default`. |
| `RIVET_NODE_VERSION` | The version number of this node. The default is 1. Increase it on every deploy. |
| `NODE_ENV` | `production` turns on production mode. Rivet's core reads it too, for the `runtime_type` label of `rivet_rivetkit_info`. |

In production mode, the host does not start a local engine. With no endpoint, `registry.start()` and `registry.serve()` raise the `RivetError` `native.endpoint_not_configured`. When the version is not set, the host logs an error: without a new version on each deploy, Rivet does not move actors to the new nodes.

These variables control the local engine, for development:

| Variable | Description |
| --- | --- |
| `RIVET_RUN_ENGINE` | `1` starts a local engine even in production mode. It cannot be used with an endpoint. |
| `RIVET_RUN_ENGINE_HOST`, `RIVET_RUN_ENGINE_PORT` | The address the local engine binds to. The defaults are `127.0.0.1` and 6420. |
| `RIVET_ENGINE_BINARY_PATH` | The engine binary to run. |
| `RIVETKIT_ENGINE_AUTO_DOWNLOAD` | `1` downloads the engine binary when none is found. |
| `RIVET_SERVICES_BINARY` | The binary of Rivet's first-party Services host. When it is set, the host starts Services with a local engine it starts. |
| `RIVET_RUN_SERVICES` | `0` keeps Services off, and `1` starts them, which fails without `RIVET_SERVICES_BINARY`. |

`RIVETKIT_RUNTIME_MODE` may be `node`, or left unset. `serverless` raises `ValueError`, because Rivet 3.1.4 disables serverless, as does any other value.

The pool must exist before the host connects: a remote engine refuses a node whose pool does not exist. Rivet's `docs/general/content/nodes.mdx` shows how to create one. When the host starts a local engine, or connects to one on `localhost`, it creates the pool itself.

When the process gets SIGINT or SIGTERM, `registry.start()` stops taking actors and waits until its actors stopped. Rivet stops them for the host, paced by the pool's eviction settings, and each actor then has the actor stop threshold, 30 seconds by default, to finish. Whatever supervises the process must allow the pool's `actor_eviction_delay` plus its `actor_eviction_period` plus that threshold, for example with Kubernetes `terminationGracePeriodSeconds`.

The wait has a ceiling, the shutdown grace period. By default it is the shutdown budget the engine sends: that same sum. Before the host learned it, the ceiling is 30 seconds. After a signal to a host that started a local engine outside production, it is 4 seconds, so a file watcher can restart the host quickly. `Registry(shutdown_grace_period=...)` sets it, in seconds or as a `timedelta`, at least 1 second. Past the ceiling, the host logs a warning and stops waiting.

Then `start()` ends the process with the same signal, as RivetKit for TypeScript does, so its exit status is 130 after SIGINT and 143 after SIGTERM, and code after `start()` does not run. As PID 1, for example in a container without an init process, it raises `SystemExit` with that status instead. A second signal ends the process at once, without waiting for actors.

Before Python exits, the SDK stops its native runtime. It waits up to 5 seconds for calls still in flight.

### Health and metrics

Rivet opens no port for health checks or metrics. Serve them from your own HTTP server, as [`examples/health.py`](examples/health.py) does:

- `registry.health()` returns a `Response` with a JSON body of `status`, `runtime` and `version`. Its status is 200 when `status` is `ok`: the registry joined the engine and the engine's pings arrive. Otherwise it is 503, and `status` is `not_started` before `start()` or `serve()`, `starting` until the registry joined the engine, `engine_ping_stale` when the engine's pings stopped arriving, `shutting_down` after a signal or `shutdown()`, and `shut_down` once serving ended.
- `registry.prometheus_metrics()` returns a `Response` with the process's metrics in the Prometheus text format, with its content type. Among them, `rivet_rivetkit_actor_runtime_callback_duration_seconds` times each run of `on_migrate`, `on_create`, `on_fork` and `on_wake`, with the hook in the label `callback` under the name Rivet's TypeScript runtime gives it, such as `onWake`, so one dashboard serves actors of both.

Both are synchronous and safe to call from another thread than the one that serves.

### Logging

`self.ctx.log` is a `logging.LoggerAdapter` over the logger `rivetkit.actor`. It adds three attributes to each record: `actor`, the name the actor is registered under, `key`, the key parts joined with `/`, and `actor_id`. A record made in an action or a plain HTTP request also gets `ray_id`, the ray ID the call came with, when it came with one, and `trace_id` and `span_id` of the call's span while [tracing](#tracing) records it, as in Rivet's TypeScript runtime. The fields you pass in `extra` come next to them, and yours win when a name is the same:

```python
self.ctx.log.info("user connected", extra={"user_id": 123})
```

`registry.start()` writes the records of the `rivetkit` logger, which holds the SDK's own records and those of `ctx.log`, to stderr, one line each:

```text
level=info actor=room key=lobby actor_id=44096d46632fd087 msg="user connected" user_id=123
```

A line has `level`, then `actor`, `key` and `actor_id` when the record has them, then `msg`, then `ray_id`, `trace_id` and `span_id` when the record has them, then the other `extra` fields in the order you gave them, then `error` with the traceback when the record has an exception. `level` is Rivet's word for the level, as in TypeScript: `warn` for `WARNING` and `fatal` for `CRITICAL`. A value that holds a space, a quote, `=`, a backslash or a character outside printable ASCII is quoted as a JSON string.

`RIVET_LOG_TIMESTAMP=1` adds `ts`, the time in milliseconds since the epoch, after `level`. `RIVET_LOG_TARGET=1` adds `target`, the logger's name, such as `rivetkit.actor`, after that. Without them a line has neither, as in TypeScript.

`Registry(log_level=...)` sets the level: `trace`, `debug`, `info`, `warn`, `error`, `fatal` or `silent`. Another word raises `ValueError`. Without it, `RIVET_LOG_LEVEL` sets the level, then `LOG_LEVEL`. The default is `warn`. In these lines `trace` is the same as `debug`, because `logging` has no lower level. An unknown word in a variable logs at `warn`, with a warning that names the variable and the value.

`start()` sets up nothing when the root logger or the `rivetkit` logger already has a handler, for example after `logging.basicConfig()`. Your own setup then decides the format and the level, and the fields are attributes of each record, such as `record.actor_id`. `await registry.serve()` and `rivetkit.testing.serve` never set up logging.

The Rust half writes its own log lines to stderr, such as warnings about the connection to the engine, from the first `Registry()` on. The `log_level` of that first registry sets their level. Without it, `RIVET_LOG_LEVEL`, `LOG_LEVEL` and then `RUST_LOG` do, and `RUST_LOG` also takes `tracing` filter directives such as `warn,rivetkit_core=debug`. An unknown word in `RIVET_LOG_LEVEL` or `LOG_LEVEL` logs at `warn` here too, with a warning. These lines have the format of TypeScript's native half:

```text
ts=2026-12-19T08:21:11.160879Z level=warn message="OpenTelemetry trace export could not be initialized" error="..."
```

| Variable | Effect on the Rust half's lines |
| --- | --- |
| `RUST_LOG_FORMAT=gcp` | One JSON object per line, in the format of Google Cloud Logging, with `severity` |
| `RIVET_LOG_TARGET=1` or `RUST_LOG_TARGET=1` | Adds `target`, the Rust module |
| `RUST_LOG_LOCATION=1` | Adds the source file and line |
| `RUST_LOG_MODULE_PATH=1` | Adds the module path |
| `RUST_LOG_SPAN_NAME=1`, `RUST_LOG_SPAN_PATH=1` | Add the current span's name, and the path of spans |
| `RUST_LOG_ANSI_COLOR=1` | Colors the line |

### Tracing

The host exports spans over OTLP when the standard OpenTelemetry environment variables turn export on. Setting `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` is enough:

```sh
OTEL_SERVICE_NAME=my-app
OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=http://collector:4318/v1/traces
OTEL_EXPORTER_OTLP_TRACES_PROTOCOL=http/protobuf
```

| Variable | Purpose |
| --- | --- |
| `OTEL_SERVICE_NAME` | The service name reported with the spans. |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | The endpoint of the trace collector. |
| `OTEL_EXPORTER_OTLP_TRACES_PROTOCOL` | `http/protobuf`, the default, `http/json` or `grpc`. |
| `OTEL_EXPORTER_OTLP_HEADERS` | Headers sent with every export, such as auth. |
| `OTEL_TRACES_SAMPLER`, `OTEL_TRACES_SAMPLER_ARG` | Sampling. An actor's `trace_sample_rate` and `action_trace_sample_rates` lower it further. |
| `OTEL_SDK_DISABLED=true` | Turns export off. |

Rivet's `docs/general/content/tracing.mdx` describes them. Each action, each plain HTTP request and each scheduled run gets a span. An action's span is named `{actor}/{action}`, such as `counter/increment`, and a plain request's `{actor}/onRequest`. The host sends spans in the background, so a slow or unreachable collector does not hold up actors. When export cannot start, for example with an unknown protocol, the host logs a warning and runs without it.

The work an action or a plain request does belongs to its span, as in Rivet's TypeScript runtime. Each SQL statement and transaction step gets a span under it, such as `rivet.sqlite.execute`, and the run of a schedule or a cron job it makes links back to it. Work outside them, such as in `on_wake`, gets no SQL spans. A call to another actor gets a span under it too, and the other actor's span joins the same trace. See [Calling other actors](#calling-other-actors). Spans your own code starts join these traces too. See [Spans of your own code](#spans-of-your-own-code).

`registry.start()` exports the spans still queued once serving ended, and waits at most 5 seconds for the collector. `await registry.serve()` does not, because export belongs to the whole process, which can serve more than one registry. A process that calls `serve()` itself awaits `rivetkit.shutdown_telemetry()` after its last `serve()` returns, or it can lose the spans of its last seconds:

```python
await registry.serve()
await rivetkit.shutdown_telemetry()
```

`shutdown_telemetry()` stops export for the rest of the process. It does nothing when export is off or already stopped.

#### Spans of your own code

`rivetkit` depends on the OpenTelemetry API, `opentelemetry-api`, and joins the spans of your code to Rivet's traces, as Rivet's TypeScript runtime does. The API records nothing by itself. To record your spans, install an OpenTelemetry SDK and an exporter, such as `opentelemetry-sdk` and `opentelemetry-exporter-otlp-proto-http`, and point the exporter at the collector that gets Rivet's spans. Rivet's spans leave through the host's own exporter, which the `OTEL_*` variables above set up, so the two exporters are separate.

An action and a plain HTTP request run with Rivet's span as the active OpenTelemetry span, so a span you start in them is a child of Rivet's span. While your span is active, the SQL statements, schedules, cron jobs and calls to other actors made in it are its children:

```python
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor

provider = TracerProvider()
provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter()))
trace.set_tracer_provider(provider)
tracer = trace.get_tracer("ledger")


class Ledger(Actor):
    @action
    async def add(self, amount):
        with tracer.start_as_current_span("ledger.add"):
            await self.ctx.sql.execute("INSERT INTO entries (amount) VALUES (?)", amount)
```

Here `ledger.add` is a child of the span `ledger/add`, and `rivet.sqlite.execute` is a child of `ledger.add`.

A client outside any actor sends the active span as `traceparent` and `tracestate`, so the actor's span joins your trace. It sends the ray ID in the baggage entry `rivet.ray.id` as `x-rivet-ray-id`, when the ray ID is at most 30 characters of letters, digits, `_` and `-`, as Rivet accepts it:

```python
from opentelemetry import baggage, context

token = context.attach(baggage.set_baggage("rivet.ray.id", ray_id))
try:
    with tracer.start_as_current_span("checkout"):
        await client.get_or_create("ledger", [account]).add(5)
finally:
    context.detach(token)
```

Of the span's trace flags, a call sends only the sampled flag. The OpenTelemetry SDK for Python gives a sampled root span the flags `03`, and rivetkit-core 3.1.4 rejects a `traceparent` with those flags.

## Not yet supported

- A bundled engine binary. TypeScript's package ships the local engine; this package does not. Set `RIVETKIT_ENGINE_AUTO_DOWNLOAD=1` or `RIVET_ENGINE_BINARY_PATH` for a local engine.
- Namespace forks, which copy a whole namespace.
- A display name and an icon in Rivet engine 3.1.4. `ActorOptions` takes `name` and `icon`, but that engine drops them. See [Options](#options).
- WebSockets that stay open while the actor sleeps, with Rivet engine 3.1.4. The option exists, but the engine closes every WebSocket when its actor sleeps. See [Hibernating WebSockets](#hibernating-websockets).
- In the client: the BARE encoding, queues, the SSE transport, and typed clients.
- Serverless hosts. Rivet 3.1.4 disables serverless, so a host is always a node. See [Running in production](#running-in-production).
- Platforms other than the six in [Install](#install): Linux with glibc 2.28 or later and Linux with musl 1.2 or later, each on x86_64 and aarch64, and macOS on Apple silicon and Intel. Nothing covers Windows or free-threaded Python.

## Contributing

[CONTRIBUTING.md](CONTRIBUTING.md) shows how to build the package from a checkout, run the unit, engine and differential tests, and run the checks that CI runs.
