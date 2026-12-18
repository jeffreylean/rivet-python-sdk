"""`AbortSignal`, in a module of its own so the HTTP types and the context share it."""

from __future__ import annotations

from . import _protocol


class AbortSignal:
    """Fires once the work it belongs to must stop.

    `self.ctx.abort_signal` fires when the actor starts to shut down, before `on_sleep` or
    `on_destroy` runs. `request.signal` fires when the client went away, when the actor starts
    to shut down, and when the request is finished.
    """

    def __init__(self, native: _protocol.Abortable) -> None:
        self._native = native

    @property
    def aborted(self) -> bool:
        """True once the signal fired."""
        return self._native.aborted

    async def wait(self) -> None:
        """Returns once the signal fired, at once if it already has."""
        await self._native.wait_aborted()
