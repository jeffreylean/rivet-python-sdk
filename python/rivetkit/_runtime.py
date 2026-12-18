"""The start order, the receive loop and action dispatch for one actor start."""

from __future__ import annotations

import asyncio
import functools
import inspect
import logging
from collections.abc import Awaitable, Callable
from typing import Any, TypeVar

from . import _codec, _protocol
from .actor import Actor, ActorDefinition
from .context import ActorContext
from .errors import RivetError, UserError

log = logging.getLogger("rivetkit")

_T = TypeVar("_T")

# `on_migrate` runs as the TypeScript runtime runs `onMigrate`.
MIGRATION_TRANSACTION = "rivetkit-migration"
MIGRATION_TRANSACTION_TIMEOUT = 300.0
# Time limits in seconds, the Node adapter's defaults. The other hooks have none, as in the
# Rust SDK.
MIGRATION_HOOK_TIMEOUT = 30.0
ACTION_TIMEOUT = 60.0


async def run_actor(definition: ActorDefinition, start: _protocol.ActorStart) -> None:
    """Starts one actor and serves its events until core closes the channel."""
    try:
        ctx = ActorContext(start.ctx)
        actor = definition.cls(ctx)
        if _overrides(definition, "on_migrate"):
            async with ctx.sql.transaction(
                name=MIGRATION_TRANSACTION, timeout=MIGRATION_TRANSACTION_TIMEOUT
            ):
                await _within(
                    MIGRATION_HOOK_TIMEOUT,
                    _call(actor.on_migrate),
                    _callback_timed_out("on_migrate", MIGRATION_HOOK_TIMEOUT),
                )
        if start.is_new and _overrides(definition, "on_create"):
            await _call(actor.on_create, _codec.decode(start.input) if start.input else None)
        if _overrides(definition, "on_wake"):
            await _call(actor.on_wake)
    except Exception as exc:
        log.exception("actor %r (%s) failed to start", definition.name, start.ctx.actor_id)
        start.fail(exc)
        raise
    start.ready()
    await _serve(definition, actor, start)


async def _serve(definition: ActorDefinition, actor: Actor, start: _protocol.ActorStart) -> None:
    """The receive loop. It owns three kinds of work: the action tasks in `actions`, the
    revocation watcher, and at most one cleanup hook, which it awaits inline."""
    actions: set[asyncio.Task[None]] = set()
    # When core revokes action execution, or when the loop ends and cancels the watcher, every
    # action task is cancelled; each one answers `actor/shutdown_timeout`.
    revocation = asyncio.ensure_future(start.ctx.wait_action_revoked())
    revocation.add_done_callback(lambda _: _cancel_all(actions))
    try:
        while (event := await start.events.recv()) is not None:
            if isinstance(event, _protocol.ActionEvent):
                task = asyncio.create_task(_run_action(definition, actor, event))
                actions.add(task)
                task.add_done_callback(functools.partial(_on_action_done, actions, event))
                if revocation.done():
                    task.cancel()
            else:
                await _run_cleanup(definition, actor, start.ctx, event)
    finally:
        revocation.cancel()
        await asyncio.gather(*actions, return_exceptions=True)


async def _run_action(
    definition: ActorDefinition, actor: Actor, event: _protocol.ActionEvent
) -> None:
    attr = definition.actions.get(event.name)
    if attr is None:
        event.fail(
            RivetError("actor", "action_not_found", f"Action `{event.name}` was not found.")
        )
        return
    try:
        output = await _within(
            ACTION_TIMEOUT,
            _call(getattr(actor, attr), *_codec.decode_args(event.args)),
            RivetError("actor", "action_timed_out", "Action timed out"),
        )
        encoded = _codec.encode(output)
    except Exception as exc:
        # A `UserError` is sent to the client on purpose. Core may hide anything else behind
        # `internal_error`, so the traceback has to be in this process's log.
        if not isinstance(exc, UserError):
            log.exception("action %r of actor %r failed", event.name, definition.name)
        event.fail(exc)
    else:
        event.reply(encoded)


def _on_action_done(
    tasks: set[asyncio.Task[None]], event: _protocol.ActionEvent, task: asyncio.Task[None]
) -> None:
    tasks.discard(task)
    # A task cancelled before it began never runs its body, so the reply is sent here.
    if task.cancelled():
        event.fail(RivetError("actor", "shutdown_timeout", "Actor shutdown timed out."))


def _cancel_all(tasks: set[asyncio.Task[None]]) -> None:
    for task in list(tasks):
        task.cancel()


async def _run_cleanup(
    definition: ActorDefinition,
    actor: Actor,
    native: _protocol.ActorContext,
    event: _protocol.CleanupEvent,
) -> None:
    """Runs `on_sleep` or `on_destroy` and answers `event` with its outcome, as the Rust SDK
    does. When core's shutdown deadline passes first, the hook is cancelled and the event is
    answered as done, as the Node adapter answers it."""
    hook = "on_sleep" if event.reason == "sleep" else "on_destroy"
    if not _overrides(definition, hook):
        event.done()
        return
    work = asyncio.ensure_future(_call(getattr(actor, hook)))
    deadline = asyncio.ensure_future(native.wait_shutdown_deadline())
    try:
        await asyncio.wait((work, deadline), return_when=asyncio.FIRST_COMPLETED)
    finally:
        deadline.cancel()
        if not work.done():
            work.cancel()
            await asyncio.wait((work,))
    if work.cancelled():
        log.warning(
            "%s of actor %r (%s) was cancelled at the shutdown deadline",
            hook,
            definition.name,
            native.actor_id,
        )
        event.done()
    elif (exc := work.exception()) is not None:
        log.error("%s of actor %r (%s) failed", hook, definition.name, native.actor_id, exc_info=exc)
        event.fail(exc)
    else:
        event.done()


def _overrides(definition: ActorDefinition, hook: str) -> bool:
    return getattr(definition.cls, hook) is not getattr(Actor, hook)


async def _call(fn: Callable[..., Any], *args: Any) -> Any:
    """Calls user code, sync or async, inside the awaiting task."""
    result = fn(*args)
    if inspect.isawaitable(result):
        result = await result
    return result


async def _within(seconds: float, work: Awaitable[_T], timed_out: RivetError) -> _T:
    """Awaits `work` for at most `seconds`. Past that, cancels it and raises `timed_out`."""
    task = asyncio.ensure_future(work)
    try:
        return await asyncio.wait_for(task, seconds)
    except asyncio.TimeoutError:
        if task.cancelled():
            raise timed_out
        raise  # `work` raised the TimeoutError itself


def _callback_timed_out(hook: str, seconds: float) -> RivetError:
    """The Node adapter's error for a lifecycle hook that overran its limit."""
    ms = _protocol.milliseconds(seconds)
    return RivetError(
        "actor",
        "callback_timed_out",
        f"callback `{hook}` timed out after {ms} ms",
        metadata={"callback_name": hook, "duration_ms": ms},
    )
