"""What a host reports about itself, against a real engine: its health, its metrics and its
log lines."""

import importlib.metadata

from gateway import call, eventually

HOST_SCRIPT = "operations_host.py"


def output(response):
    status, body = response
    assert status == 200, body
    return body["output"]


def test_health_is_200_and_ok_once_the_engine_pings_the_host(host, key):
    # The envoy counts as healthy from the engine's first ping, which follows the init.
    def healthy():
        health = output(call("operations", "health", key))
        return health if health["status"] == 200 else None

    assert eventually(healthy)["body"] == {
        "status": "ok",
        "runtime": "rivetkit",
        "version": importlib.metadata.version("rivetkit"),
    }


def test_metrics_are_the_prometheus_text_with_rivetkit_info(host, key):
    metrics = output(call("operations", "metrics", key))
    assert metrics["content_type"].startswith("text/plain")
    assert "rivetkit_info" in metrics["body"]


def test_an_action_that_logs_at_every_level_with_extra_still_answers(host, key):
    assert output(call("operations", "log", key, 123)) == 123
