"""Host for test_gateway_operations.py: actions that report the registry's health and metrics,
and one that logs through `ctx.log`."""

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

    @action
    def log(self, user_id):
        log = self.ctx.log
        for method in (log.debug, log.info, log.warning, log.error, log.critical):
            method("operations log", extra={"user_id": user_id, "method": method.__name__})
        try:
            raise ValueError("logged on purpose")
        except ValueError:
            log.exception("operations log", extra={"user_id": user_id})
        return user_id


registry = Registry()
registry.register("operations", Operations)
registry.start()
