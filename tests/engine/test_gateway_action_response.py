"""`on_before_action_response` against a real engine."""

from gateway import call, eventually

HOST_SCRIPT = "action_response_host.py"


def output(response):
    status, body = response
    assert status == 200, body
    return body["output"]


def seen(key):
    """What the hook saw, as the hook's own wrapping of the `seen` action returns it."""
    return output(call("wrapper", "seen", key))["output"]


def test_the_hook_replaces_the_output_with_what_it_returns(host, key):
    assert output(call("wrapper", "echo", key, 1, "two")) == {
        "name": "echo",
        "args": [1, "two"],
        "output": [1, "two"],
    }


def test_a_scheduled_run_goes_through_the_hook(host, key):
    output(call("wrapper", "schedule_echo", key, "later"))

    def scheduled():
        return [entry for entry in seen(key) if entry["fire"] is not None]

    [entry] = eventually(scheduled, timeout=15)
    assert entry == {"name": "echo", "args": ["later"], "fire": "at"}


def test_a_user_error_from_the_hook_reaches_the_client(host, key):
    status, body = call("wrapper", "refused_by_hook", key)
    assert status == 400, body
    assert (body["group"], body["code"]) == ("user", "hook_refused")


def test_a_hook_past_action_timeout_fails_with_action_timed_out(host, key):
    status, body = call("impatient_wrapper", "slow_hook", key)
    assert (status, body["code"]) == (408, "action_timed_out")
