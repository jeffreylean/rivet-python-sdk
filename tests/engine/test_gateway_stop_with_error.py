"""`ctx.stop_with_error` against a real engine."""

from gateway import call, eventually

HOST_SCRIPT = "stop_with_error_host.py"


def output(response):
    status, body = response
    assert status == 200, body
    return body["output"]


def test_stop_with_error_runs_on_sleep_and_the_next_call_wakes_the_actor(host, key):
    output(call("crashy", "add", key, "kept"))
    # The answer to the call that stops the actor is not part of the behavior under test.
    call("crashy", "crash", key, "boom")

    def woken_again():
        status, body = call("crashy", "hooks", key)
        hooks = body["output"] if status == 200 else []
        return hooks if hooks.count("on_wake") >= 2 else None

    hooks = eventually(woken_again, timeout=60)
    assert hooks[:3] == ["on_wake", "on_sleep", "on_wake"]
    assert output(call("crashy", "notes", key)) == ["kept"]
