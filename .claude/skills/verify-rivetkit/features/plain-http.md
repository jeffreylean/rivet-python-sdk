# Plain HTTP

An actor with `on_request` answers plain HTTP requests sent to its gateway route. It sees the method, the path, the query, the headers and the body, and answers with a `rivetkit.Response` that sets the status, the headers and a whole or streamed body. Each request runs the connection hooks around it, and a request past the action timeout fails.

## Sub-features

- `http-echo` reads the method, path, query, a header and the body, and answers with JSON, a status and a header.
- `http-types` answers text, JSON, bytes and an empty 204 body.
- `http-status` answers a custom status and custom headers.
- `http-stream` streams a body in pieces.
- `http-errors` answers a raised `UserError` and a crash.
- `http-params` passes `x-rivet-conn-params` to `on_before_connect`, which can refuse the request.
- `http-timeout` fails a request that runs past the action timeout.

## How to get to it (user POV)

- Any method on `/gateway/<actor>/request/<path>?rvt-namespace=default&rvt-method=getOrCreate&rvt-key=<key>&rvt-pool=default`, with the header `x-rivet-token: default`.
- `await handle.fetch(path, method=..., headers=..., body=...)` with `rivetkit.client`.

## Driving it with verify.py

Preconditions:

- `tests/parity/python_host.py` is launched. Its `twin-py` actor answers the paths below.

- **Echo.** Run `.venv/bin/python $S/verify.py request twin-py '/echo?q=1&r=two' --key h1 --method POST --body hello --header x-test:seen`. Status `201`, header `x-echo: yes`, and a JSON body with method `POST`, path `/echo`, query `{"q": "1", "r": "two"}`, header `seen` and body `hello`.
- **Text.** Run `.venv/bin/python $S/verify.py request twin-py /text --key h1`. Status `200`, content type `text/plain; charset=utf-8` and body `plain text`.
- **Status and headers.** Run `.venv/bin/python $S/verify.py request twin-py /teapot --key h1`. Status `418`, header `x-twin: teapot` and body `short and stout`.
- **Stream.** Run `.venv/bin/python $S/verify.py request twin-py /stream --key h1`. Header `transfer-encoding: chunked` and body `first\nsecond\nthird\n`.
- **User error.** Run `.venv/bin/python $S/verify.py request twin-py /user-error --key h1`. Status `400` with code `refused` and metadata `{"path": "/user-error"}`.
- **Crash.** Run `.venv/bin/python $S/verify.py request twin-py /crash --key h1`. Status `500` with code `internal_error`, and no `secret-detail-7f3a` in the body.
- **Params and refusal.** Run `.venv/bin/python $S/verify.py request twin-py /echo --key h1 --params '{"token": "abc"}'`, whose body has params `{"token": "abc"}`. With `--params '{"reject": "no entry"}'` the status is `400` with code `closed`.
- **Timeout.** Run `.venv/bin/python $S/verify.py request twin-py /slow --key h1`. Status `408` after about 1 s.

## Gotchas

- A Python response with a whole body carries `content-length`. A TypeScript actor's response is chunked instead, which the differential tests list.
- `--header` takes `name:value` with no space after the colon.
- A query in the path needs shell quotes, since `&` ends the command otherwise.
