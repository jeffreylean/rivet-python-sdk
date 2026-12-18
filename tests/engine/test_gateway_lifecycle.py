from gateway import call, eventually

HOST_SCRIPT = "lifecycle_host.py"


def output(response):
    status, body = response
    assert status == 200, body
    return body["output"]


def hooks_once_served(key, **kwargs):
    """The `hooks` output, or None while the actor cannot serve the call."""
    status, body = call("lifecycle", "hooks", key, **kwargs)
    return body["output"] if status == 200 else None


def test_on_create_gets_the_input_once_and_on_wake_runs_on_every_start(host, key):
    first = output(call("lifecycle", "hooks", key, input={"topic": "rust"}))
    assert first == {"counts": {"on_create": 1, "on_wake": 1}, "input": {"topic": "rust"}}
    host.restart()
    again = output(call("lifecycle", "hooks", key, input={"topic": "ignored"}))
    assert (again["counts"]["on_create"], again["counts"]["on_wake"]) == (1, 2)
    assert again["input"] == {"topic": "rust"}


def test_an_actor_created_without_input_gets_none(host, key):
    assert output(call("lifecycle", "hooks", key))["input"] is None


def test_ctx_sleep_runs_on_sleep_and_the_next_call_wakes_the_actor(host, key):
    assert output(call("lifecycle", "aborted", key)) is False
    output(call("lifecycle", "request_sleep", key))

    def woken_again():
        hooks = hooks_once_served(key)
        return hooks if hooks and hooks["counts"]["on_wake"] == 2 else None

    assert eventually(woken_again)["counts"]["on_sleep"] == 1
    assert output(call("lifecycle", "cleanups", key, key)) == [["on_sleep", True]]


def test_ctx_destroy_runs_on_destroy_then_get_or_create_makes_a_new_empty_actor(host, key):
    first = output(call("lifecycle", "hooks", key, input={"generation": 1}))
    assert first["input"] == {"generation": 1}
    output(call("lifecycle", "request_destroy", key))
    # The destroyed actor's database is gone, so another actor reports its cleanup.
    observer = key + "-observer"
    assert eventually(lambda: output(call("lifecycle", "cleanups", observer, key))) == [
        ["on_destroy", True]
    ]
    # destroy.mdx: a `getOrCreate` request after the destroy creates a new, empty actor.
    recreated = eventually(lambda: hooks_once_served(key, input={"generation": 2}))
    assert recreated == {"counts": {"on_create": 1, "on_wake": 1}, "input": {"generation": 2}}
