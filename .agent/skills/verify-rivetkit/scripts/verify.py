"""Launch, drive and prove a rivetkit host on the local Rivet engine, keeping the evidence.

Run every subcommand with the checkout's own Python, from the repository root:

    .venv/bin/python .agent/skills/verify-rivetkit/scripts/verify.py <subcommand> ...

`launch` and `parity` start an engine, so run them under scripts/engine-lock.sh. Evidence goes
to .rivetkit/verify/<run>/, which no subcommand ever deletes.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import cbor2

ROOT = Path(__file__).resolve().parents[4]
VERIFY = ROOT / ".rivetkit" / "verify"
CURRENT = VERIFY / "current.json"
sys.path.insert(0, str(ROOT / "tests" / "engine"))

from gateway import BASE_URL, POOL, TOKEN, fetch, post_action  # noqa: E402

from rivetkit._serve_config import CONNECTION_VARIABLES  # noqa: E402


def git_head() -> str:
    return subprocess.run(
        ["git", "rev-parse", "--short", "HEAD"], cwd=ROOT, capture_output=True, text=True
    ).stdout.strip()


def new_run(name: str) -> Path:
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    run = VERIFY / f"{stamp}-{name}"
    run.mkdir(parents=True)
    return run


def engine_env(**extra: str) -> tuple[dict[str, str], str]:
    """The environment of a process that starts a local engine, with an empty engine store of
    its own, and that store. It leaves out the variables that would point the process at
    another engine, such as production."""
    store = tempfile.mkdtemp(prefix="rivetkit-verify-store-")
    env = {k: v for k, v in os.environ.items() if k not in CONNECTION_VARIABLES}
    env.update(RIVETKIT_ENGINE_AUTO_DOWNLOAD="1", RIVETKIT_STORAGE_PATH=store, **extra)
    return env, store


def alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


def current() -> dict[str, Any] | None:
    """The launched run, or None when no supervisor from this checkout is alive."""
    if not CURRENT.exists():
        return None
    launched = json.loads(CURRENT.read_text())
    return launched if alive(launched["supervisor"]) else None


def listeners(port: int) -> str:
    return subprocess.run(
        ["lsof", "-nP", f"-iTCP:{port}", "-sTCP:LISTEN"], capture_output=True, text=True
    ).stdout.strip()


def get(path: str) -> tuple[int, Any]:
    request = urllib.request.Request(BASE_URL + path, headers={"x-rivet-token": TOKEN})
    try:
        with urllib.request.urlopen(request, timeout=2) as response:
            return response.status, json.loads(response.read() or b"null")
    except urllib.error.HTTPError as error:
        return error.code, None
    except OSError:
        return 0, None


def record(entry: dict[str, Any]) -> None:
    """Prints `entry` and appends it to the transcript of the launched run."""
    launched = current()
    entry = {"at": datetime.now(timezone.utc).isoformat(), **entry}
    text = json.dumps(entry, default=repr)
    print(text)
    if launched is not None:
        with open(Path(launched["run"]) / "transcript.jsonl", "a") as transcript:
            transcript.write(text + "\n")


def launch(args: argparse.Namespace) -> int:
    """Starts the host, waits until its registry joined the engine, prints READY, then runs
    until the host exits or `stop` signals this supervisor."""
    if current() is not None:
        print(f"refusing: a run is already launched: {CURRENT.read_text()}", file=sys.stderr)
        return 3
    host = Path(args.host).resolve()
    run = new_run(host.stem)
    env, store = engine_env()
    log = open(run / "host.log", "w")
    process = subprocess.Popen(
        [sys.executable, str(host)], cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT
    )
    launched = {
        "supervisor": os.getpid(),
        "host_pid": process.pid,
        "host": str(host.relative_to(ROOT)) if host.is_relative_to(ROOT) else str(host),
        "run": str(run),
        "store": store,
        "head": git_head(),
        "started": datetime.now(timezone.utc).isoformat(),
    }
    (run / "launch.json").write_text(json.dumps(launched, indent=2))
    stopping = False

    def stop(*_: Any) -> None:
        nonlocal stopping
        stopping = True
        if process.poll() is None:
            process.send_signal(signal.SIGINT)

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    try:
        deadline = time.monotonic() + 180
        while not stopping and process.poll() is None:
            health, _ = get("/health")
            _, nodes = get(f"/pools/{POOL}/nodes?namespace=default")
            if health == 200 and nodes and nodes.get("nodes"):
                CURRENT.write_text(json.dumps(launched, indent=2))
                print(f"READY {run}", flush=True)
                break
            if time.monotonic() > deadline:
                print("the registry did not join the engine within 180 s", file=sys.stderr)
                stop()
            time.sleep(0.5)
        while True:
            try:
                code = process.wait(timeout=60 if stopping else None)
                break
            except subprocess.TimeoutExpired:
                process.kill()
    finally:
        CURRENT.unlink(missing_ok=True)
        shutil.rmtree(store, ignore_errors=True)
        log.close()
    launched["exit"] = code
    launched["stopped"] = datetime.now(timezone.utc).isoformat()
    (run / "launch.json").write_text(json.dumps(launched, indent=2))
    print(f"STOPPED exit={code} evidence={run}", flush=True)
    return 0 if stopping and code in (0, -signal.SIGINT, 130) else 1


def stop(args: argparse.Namespace) -> int:
    """Signals the supervisor of the launched run and waits until the host and its engine
    are gone."""
    launched = current()
    if launched is None:
        print("nothing launched from this checkout")
        return 0
    os.kill(launched["supervisor"], signal.SIGTERM)
    deadline = time.monotonic() + 90
    while alive(launched["supervisor"]) or alive(launched["host_pid"]):
        if time.monotonic() > deadline:
            print("the supervisor is still running after 90 s", file=sys.stderr)
            return 1
        time.sleep(0.5)
    while listeners(6420) and time.monotonic() < deadline:
        time.sleep(0.5)
    print(f"stopped; evidence kept in {launched['run']}")
    return 0 if not listeners(6420) else 1


def doctor(args: argparse.Namespace) -> int:
    """Read-only: is the launched instance worth driving?"""
    problems = []
    print(f"checkout: {ROOT} at {git_head()}")
    try:
        import rivetkit

        print(f"rivetkit: {rivetkit.__file__}")
    except ImportError as error:
        problems.append(f"rivetkit does not import: {error}; build it with maturin develop")
    launched = current()
    lock = os.environ.get("RIVETKIT_ENGINE_LOCK", "/tmp/rivetkit-engine.lock")
    holder = Path(lock, "pid")
    print(f"engine lock {lock}: held by {holder.read_text().strip() if holder.exists() else '-'}")
    served = listeners(6420)
    if launched is None:
        print("launched run: none")
        if served:
            problems.append(f"port 6420 is served, but not by a run of this checkout:\n{served}")
    else:
        print(f"launched run: {json.dumps(launched)}")
        health, _ = get("/health")
        _, nodes = get(f"/pools/{POOL}/nodes?namespace=default")
        print(
            f"engine health: {health}; nodes in pool {POOL}: {len((nodes or {}).get('nodes', []))}"
        )
        if health != 200 or not (nodes or {}).get("nodes"):
            problems.append("the engine is not healthy or the host has not joined it")
        if not alive(launched["host_pid"]):
            problems.append("the host process has exited; read its host.log")
        if launched["head"] != git_head():
            problems.append(f"the host runs {launched['head']}, not HEAD; launch it again")
    node = shutil.which("node")
    version = node and subprocess.run([node, "--version"], capture_output=True, text=True).stdout
    has_modules = (ROOT / "tests/parity/ts_host/node_modules").exists()
    print(f"node for parity: {(version or 'missing').strip()}; ts_host npm ci done: {has_modules}")
    for problem in problems:
        print(f"PROBLEM: {problem}")
    return 1 if problems else 0


def parse(values: list[str]) -> list[Any]:
    return [json.loads(value) for value in values]


def call(args: argparse.Namespace) -> int:
    """Calls an action the way a user does: through the gateway over HTTP, through the
    Python client, or through a client connection that also listens for an event."""
    arguments = parse(args.args)
    params = json.loads(args.params) if args.params else None
    create_input = json.loads(args.input) if args.input else None
    request = {
        "via": args.via,
        "actor": args.actor,
        "action": args.action,
        "key": args.key,
        "args": arguments,
        "params": params,
        "input": create_input,
        "encoding": args.encoding,
    }
    if args.via == "http":
        body = {"args": arguments}
        status, headers, answer = post_action(
            args.actor,
            args.action,
            args.key,
            cbor2.dumps(body) if args.encoding == "cbor" else json.dumps(body).encode(),
            input=create_input,
            params=params,
            headers={"x-rivet-encoding": args.encoding},
            pool=args.pool,
        )
        decoded = cbor2.loads(answer) if args.encoding == "cbor" else json.loads(answer)
        record({"request": request, "status": status, "headers": headers, "body": decoded})
        return 0 if status == 200 else 1
    outcome = asyncio.run(client_call(args, arguments, params, create_input))
    record({"request": request, **outcome})
    return 0 if "returned" in outcome else 1


async def client_call(
    args: argparse.Namespace, arguments: list[Any], params: Any, create_input: Any
) -> Any:
    from rivetkit import RivetError
    from rivetkit.client import Client

    async with Client(BASE_URL, encoding=args.encoding) as client:
        handle = client.get_or_create(
            args.actor,
            args.key,
            params=params,
            create_with_input=create_input,
            pool_name=args.pool,
        )
        try:
            if args.via == "client":
                return {"returned": await handle.action(args.action, *arguments)}
            events: list[Any] = []
            async with handle.connect() as conn:
                if args.listen:
                    conn.on(args.listen, lambda *payload: events.append(list(payload)))
                returned = await conn.action(args.action, *arguments)
                await asyncio.sleep(args.wait)
            return {"returned": returned, "events": events}
        except RivetError as error:
            return {
                "raised": type(error).__name__,
                "group": error.group,
                "code": error.code,
                "message": error.message,
                "metadata": error.metadata,
            }


def request(args: argparse.Namespace) -> int:
    """Sends a plain HTTP request to the actor's `on_request`."""
    headers = dict(header.split(":", 1) for header in args.header)
    status, answer_headers, body = fetch(
        args.actor,
        args.key,
        args.path,
        method=args.method,
        headers=headers,
        body=args.body.encode() if args.body is not None else None,
        params=json.loads(args.params) if args.params else None,
        pool=args.pool,
    )
    record(
        {
            "request": {
                "actor": args.actor,
                "key": args.key,
                "path": args.path,
                "method": args.method,
                "headers": headers,
                "body": args.body,
                "params": args.params,
            },
            "status": status,
            "headers": answer_headers,
            "body": body.decode(errors="replace"),
        }
    )
    return 0


def parity(args: argparse.Namespace) -> int:
    """Runs the differential tests against the TypeScript SDK and keeps their report."""
    if current() is not None:
        print("refusing: stop the launched run first; the parity tests start their own engine")
        return 3
    run = new_run("parity")
    env, store = engine_env(RIVETKIT_PARITY_TEST="1")
    command = [sys.executable, "-m", "pytest", "-p", "no:cacheprovider", "-rA", "tests/parity"]
    command += [f"--junitxml={run / 'junit.xml'}", *args.pytest]
    with open(run / "pytest.log", "w") as log:
        code = subprocess.run(command, cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT)
    shutil.rmtree(store, ignore_errors=True)
    print((run / "pytest.log").read_text().strip().splitlines()[-1])
    print(f"exit={code.returncode} evidence={run}")
    return code.returncode


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("doctor", help=doctor.__doc__).set_defaults(run=doctor)
    commands.add_parser("stop", help=stop.__doc__).set_defaults(run=stop)
    command = commands.add_parser("launch", help=launch.__doc__)
    command.add_argument("host", help="the host script, such as examples/counter.py")
    command.set_defaults(run=launch)
    command = commands.add_parser("call", help=call.__doc__)
    command.add_argument("actor")
    command.add_argument("action")
    command.add_argument("args", nargs="*", help="each argument as JSON")
    command.add_argument("--key", required=True)
    command.add_argument("--params", help="connection params as JSON")
    command.add_argument("--input", help="create input as JSON, for the call that creates")
    command.add_argument("--encoding", choices=["json", "cbor"], default="json")
    command.add_argument("--via", choices=["http", "client", "connection"], default="http")
    command.add_argument("--listen", help="with --via connection, an event to subscribe to")
    command.add_argument("--wait", type=float, default=1.0, help="seconds to wait for events")
    command.add_argument("--pool", default=POOL)
    command.set_defaults(run=call)
    command = commands.add_parser("request", help=request.__doc__)
    command.add_argument("actor")
    command.add_argument("path")
    command.add_argument("--key", required=True)
    command.add_argument("--method", default="GET")
    command.add_argument("--body")
    command.add_argument("--header", action="append", default=[], help="name:value")
    command.add_argument("--params", help="connection params as JSON")
    command.add_argument("--pool", default=POOL)
    command.set_defaults(run=request)
    command = commands.add_parser(
        "parity", help=parity.__doc__, usage="verify.py parity [pytest arguments]"
    )
    command.set_defaults(run=parity)
    args, args.pytest = parser.parse_known_args()
    if args.pytest and args.run is not parity:
        parser.error(f"unrecognized arguments: {' '.join(args.pytest)}")
    return int(args.run(args))


if __name__ == "__main__":
    sys.exit(main())
