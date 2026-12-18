"""Host for test_gateway_operations.py: actions that report the registry's health and metrics."""

from rivetkit import Actor, Registry, action


class Operations(Actor):
    @action
    def health(self):
        response = registry.health()
        return {"status": response.status, "body": response.json()}

    @action
    def metrics(self):
        response = registry.prometheus_metrics()
        return {"content_type": response.headers["content-type"], "body": response.text()}


registry = Registry()
registry.register("operations", Operations)
registry.start()
