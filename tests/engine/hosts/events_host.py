"""Host for test_gateway_events.py: a room that broadcasts, whispers and refuses one event."""

from rivetkit import Actor, Registry, UserError, action


class Room(Actor):
    def on_subscribe(self, conn, event_name):
        if event_name == "secrets":
            raise UserError("no secrets here", code="subscription_refused")

    @action
    def say(self, *args):
        self.ctx.broadcast("message", *args)

    @action
    def whisper(self, conn_id, text):
        self.ctx.conns[conn_id].send("message", text)

    @action
    def ping(self):
        return "pong"


registry = Registry()
registry.register("room", Room)
registry.start()
