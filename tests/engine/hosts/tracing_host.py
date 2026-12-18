"""Host for test_gateway_tracing.py: two actions, each with a span of its own. The test sets the
OTel variables that turn trace export on."""

from rivetkit import Actor, Registry, action


class Traced(Actor):
    @action
    def first(self):
        return "first"

    @action
    def second(self):
        return "second"


registry = Registry()
registry.register("traced", Traced)
registry.start()
