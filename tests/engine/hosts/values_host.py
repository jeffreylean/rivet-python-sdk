"""Host for test_gateway_values.py: an actor that returns what reached it, with the Python
type of each argument, so a test sees both what the actor decoded and what the client did."""

from rivetkit import Actor, Registry, action


class Mirror(Actor):
    @action
    def reflect(self, *values):
        return {
            "types": [type(value).__name__ for value in values],
            "values": list(values),
            "params": self.ctx.conn.params,
        }


registry = Registry()
registry.register("mirror", Mirror)
registry.start()
