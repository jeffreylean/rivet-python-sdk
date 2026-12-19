import time

from gateway import call, eventually

HOST_SCRIPT = "lifecycle_host.py"


def output(response):
    status, body = response
    assert status == 200, body
    return body["output"]


def served(actor, action, key, *args, **kwargs):
    """The output of `action`, or None while the actor cannot serve the call."""
    status, body = call(actor, action, key, *args, **kwargs)
    return body["output"] if status == 200 else None


def hooks_once_served(key, **kwargs):
    """The `hooks` output, or None while the actor cannot serve the call."""
    return served("lifecycle", "hooks", key, **kwargs)


def test_on_create_gets_the_input_once_and_on_wake_runs_on_every_start(host, key):
    first = output(call("lifecycle", "hooks", key, input={"topic": "rust"}))
    assert first == {"counts": {"on_create": 1, "on_wake": 1}, "input": {"topic": "rust"}}
    host.restart()
    again = output(call("lifecycle", "hooks", key, input={"topic": "ignored"}))
    assert (again["counts"]["on_create"], again["counts"]["on_wake"]) == (1, 2)
    assert again["input"] == {"topic": "rust"}


def test_a_start_that_fails_after_on_create_does_not_run_on_create_again(host, key):
    # The first start fails in `on_wake`. Had it not recorded that the actor initialized, the
    # next start would run `on_create` again, whose INSERT then fails every start.
    assert eventually(lambda: served("fails_first_wake", "created", key), timeout=60) == 1


def test_on_migrate_is_told_whether_the_start_is_the_actor_first(host, key):
    assert output(call("lifecycle", "migrations", key)) == [True]
    output(call("lifecycle", "request_sleep", key))
    assert eventually(lambda: served("lifecycle", "migrations", key) == [True, False])


def test_the_actor_knows_its_namespace_and_key(host, key):
    assert output(call("lifecycle", "identity", key)) == {"namespace": "default", "key": [key]}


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


def test_an_action_past_action_timeout_is_408_and_the_actor_keeps_serving(host, key):
    status, body = call("impatient", "wait", key, 5)
    assert (status, body["code"]) == (408, "action_timed_out")
    assert call("impatient", "wait", key, 0) == (200, {"output": "waited"})


def test_an_actor_with_a_one_second_sleep_timeout_sleeps_by_itself(host, key):
    assert output(call("sleepy", "hooks", key))["counts"] == {"on_create": 1, "on_wake": 1}
    # A call is activity that restarts the idle timer, so wait without calling.
    time.sleep(5)
    counts = output(call("sleepy", "hooks", key))["counts"]
    assert (counts["on_sleep"], counts["on_wake"]) == (1, 2)
