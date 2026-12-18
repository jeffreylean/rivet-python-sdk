"""`keep_awake`, `wait_until` and the abort signal against a real engine. The actor sleeps after
one idle second, and any request wakes it, so the tests wait without calling."""

import time

from gateway import call

HOST_SCRIPT = "keep_awake_host.py"


def output(response):
    status, body = response
    assert status == 200, body
    return body["output"]


def napper(action, key, *args):
    return output(call("napper", action, key, *args))


def test_an_idle_actor_sleeps_about_a_second_after_a_call(host, key):
    called = napper("now", key)
    time.sleep(4)
    [slept] = napper("slept_after", key, called)
    assert slept < called + 3


def test_keep_awake_holds_off_sleep_until_its_task_ends(host, key):
    called = napper("hold", key, 4)
    time.sleep(8)
    [slept] = napper("slept_after", key, called)
    assert slept >= called + 4


def test_awaiting_keep_awake_gives_the_result_of_the_work(host, key):
    assert napper("double", key, 21) == 42


def test_wait_until_does_not_hold_off_sleep_and_runs_until_its_write_at_shutdown(host, key):
    called = napper("note_at_shutdown", key, "bye")
    time.sleep(4)
    [slept] = napper("slept_after", key, called)
    assert slept < called + 3
    assert napper("notes", key) == ["bye"]


def test_the_abort_signal_has_not_fired_inside_an_action(host, key):
    assert napper("aborted", key) is False
