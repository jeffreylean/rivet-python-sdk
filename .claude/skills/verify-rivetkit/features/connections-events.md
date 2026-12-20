# Connections and events

A client can open a connection to an actor over a WebSocket, call actions on it, and subscribe to events that the actor broadcasts. Connection params reach `on_before_connect`, which can refuse the connection, and the actor sees them as `conn.params`.

## Sub-features

- `conn-params` passes params that the actor reads in `on_before_connect` and as `conn.params`.
- `conn-refused` refuses a call or a connection whose params `on_before_connect` rejects.
- `conn-action` calls an action over an open connection.
- `conn-event` delivers a broadcast to a connection that subscribed to the event.
- `conn-chat` posts to `examples/chat_room.py`, which stores the message and broadcasts it.

## How to get to it (user POV)

- `async with client.get_or_create(<actor>, <key>, params=...).connect() as conn`, then `conn.on(<event>, callback)` and `await conn.<action>(...)`.
- The gateway's connection route `/gateway/<actor>/connect`, with the `rivet`, `rivet_encoding.json`, `rivet_token.default` and `rivet_conn_params.<params>` WebSocket subprotocols.
- The header `x-rivet-conn-params` on an HTTP action, which runs the same hooks.

## Driving it with verify.py

Preconditions:

- `tests/parity/python_host.py` is launched for the `twin-py` steps, and `examples/chat_room.py` for the chat steps.

- **Params reach the actor.** Run `.venv/bin/python $S/verify.py call twin-py params --key c1 --params '{"token": "abc"}' --via connection`. `returned` is `{"token": "abc"}`.
- **Refused.** Run `.venv/bin/python $S/verify.py call twin-py params --key c1 --params '{"reject": "no entry"}' --via connection`. `raised` is `UserError` with code `closed`, message `this twin is closed` and metadata `{"reason": "no entry"}`. The same params on `--via http` give status `400` with that code.
- **Event.** Run `.venv/bin/python $S/verify.py call twin-py shout '"news"' 1 '"two"' --key c1 --via connection --listen news`. `returned` is `2` and `events` is `[[1, "two"]]`.
- **Chat post and read-back.** With `examples/chat_room.py` launched, run `.venv/bin/python $S/verify.py call chat_room post '"hello"' --key lobby --params '{"name": "ann"}' --via connection --listen message`. `events` is `[["ann", "hello"]]`. Then run `.venv/bin/python $S/verify.py call chat_room history --key lobby --params '{"name": "bob"}'`, whose `body` is `{"output": [["ann", "hello"]]}`.
- **Chat refusal.** Run `.venv/bin/python $S/verify.py call chat_room members --key lobby`. Status `400` and code `name_required`, since the call sent no `name` param.

## Gotchas

- `verify.py` subscribes before it calls the action, and the subscription goes out on the socket first, so the event of that same call arrives. An event broadcast before the subscription never arrives.
- `--wait` sets how long the connection stays open for events after the action returns. The default is 1 s.
- A refused connection raises on the first action, not when it opens.
