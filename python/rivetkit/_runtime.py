"""The start order, the receive loop and action dispatch for one actor start."""

from __future__ import annotations

import asyncio
import functools
import inspect
import logging

from . import _codec, _protocol
from .actor import Actor, ActorDefinition
from .context import ActorContext
from .errors import RivetError, UserError

log = logging.getLogger("rivetkit")

# `on_migrate` runs as the TypeScript runtime runs `onMigrate`.
MIGRATION_TRANSACTION = "rivetkit-migration"
MIGRATION_TRANSACTION_TIMEOUT = 300.0
MIGRATION_HOOK_TIMEOUT = 30.0


async def run_actor(definition: ActorDefinition, start: _protocol.ActorStart) -> None:
    """Starts one actor and serves its events until core closes the channel."""
    try:
        ctx = ActorContext(start.ctx)
        actor = definition.cls(ctx)
        if definition.cls.on_migrate is not Actor.on_migrate:
            async with ctx.sql.transaction(
                name=MIGRATION_TRANSACTION, timeout=MIGRATION_TRANSACTION_TIMEOUT
            ):
                await asyncio.wait_for(actor.on_migrate(), MIGRATION_HOOK_TIMEOUT)
    except Exception as exc:
        log.exception("actor %r (%s) failed to start", definition.name, start.ctx.actor_id)
        start.fail(exc)
        raise
    start.ready()
    await _serve(definition, actor, start.events)


async def _serve(
    definition: ActorDefinition, actor: Actor, events: _protocol.ActorEvents
) -> None:
    tasks: set[asyncio.Task[None]] = set()
    try:
        while (event := await events.recv()) is not None:
            if isinstance(event, _protocol.ActionEvent):
                task = asyncio.create_task(_run_action(definition, actor, event))
                tasks.add(task)
                task.add_done_callback(functools.partial(_on_action_done, tasks, event))
            else:
                event.done()
    finally:
        unfinished = list(tasks)
        for task in unfinished:
            task.cancel()
        await asyncio.gather(*unfinished, return_exceptions=True)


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
        output = getattr(actor, attr)(*_codec.decode_args(event.args))
        if inspect.isawaitable(output):
            output = await output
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
