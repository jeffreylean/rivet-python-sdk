from rivetkit import Actor, Registry, action


class Mirror(Actor):
    @action
    def reflect(self, *values):
        return {
            "types": [type(value).__name__ for value in values],
            "values": list(values),
            "params": self.ctx.conn.params,
        }

    @action
    def count(self, *values):
        return len(values)


registry = Registry()
registry.register("mirror", Mirror)
registry.start()
