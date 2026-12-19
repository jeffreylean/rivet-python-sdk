"""Reminders. A client asks for a reminder some seconds from now; when it is due, the actor
stores it and broadcasts it to every connection subscribed to `reminder`. A daily job forgets
reminders sent more than a week ago.

Run it with `python examples/reminders.py`; README.md shows how to call it.
"""

import math
import time

from rivetkit import Actor, Registry, UserError, action

WEEK = 7 * 24 * 60 * 60


class Reminders(Actor):
    async def on_migrate(self, is_new):
        await self.ctx.sql.execute(
            "CREATE TABLE IF NOT EXISTS sent "
            "(id INTEGER PRIMARY KEY, schedule_id TEXT, text TEXT NOT NULL, sent_at REAL NOT NULL)"
        )

    async def on_create(self, input):
        # Runs once, so the job is set once. Rivet keeps it across sleeps and restarts.
        await self.ctx.cron.every("forget_old", 24 * 60 * 60, "forget_old")

    @action
    async def remind(self, delay, text):
        """Sends `text` as a reminder `delay` seconds from now. Returns the schedule ID."""
        if not isinstance(delay, (int, float)) or not math.isfinite(delay) or delay < 0:
            raise UserError("delay is a number of seconds, zero or more", code="bad_delay")
        if not isinstance(text, str) or not text:
            raise UserError("a reminder is a non-empty string", code="empty_reminder")
        return await self.ctx.schedule.after(delay, "send_reminder", text)

    @action
    async def send_reminder(self, text):
        # A client can call this action too; then there is no schedule ID.
        fire = self.ctx.scheduled_fire
        await self.ctx.sql.execute(
            "INSERT INTO sent (schedule_id, text, sent_at) VALUES (?, ?, ?)",
            None if fire is None else fire.id,
            text,
            time.time(),
        )
        self.ctx.broadcast("reminder", text)

    @action
    async def pending(self):
        """The reminders not sent yet, soonest first."""
        events = await self.ctx.schedule.list()
        return [
            {"id": event.id, "text": event.args[0], "due_at": event.run_at}
            for event in sorted(events, key=lambda event: event.run_at)
            if event.action == "send_reminder"
        ]

    @action
    async def cancel(self, id):
        """Cancels a pending reminder. Returns False when there is none with `id`."""
        return await self.ctx.schedule.cancel(id)

    @action
    async def sent(self):
        """The reminders sent in the last week, oldest first."""
        rows = await self.ctx.sql.execute("SELECT schedule_id, text, sent_at FROM sent ORDER BY id")
        return [
            {"id": row["schedule_id"], "text": row["text"], "sent_at": row["sent_at"]}
            for row in rows
        ]

    @action
    async def forget_old(self):
        await self.ctx.sql.execute("DELETE FROM sent WHERE sent_at < ?", time.time() - WEEK)


registry = Registry()
registry.register("reminders", Reminders)

if __name__ == "__main__":
    registry.start()
