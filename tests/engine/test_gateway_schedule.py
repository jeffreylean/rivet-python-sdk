"""One-shot schedules against a real engine."""

import time

from gateway import call, eventually

HOST_SCRIPT = "schedule_host.py"


def output(response):
    status, body = response
    assert status == 200, body
    return body["output"]


def runs(key, actor="planner"):
    return output(call(actor, "runs", key))


def test_after_runs_the_action_with_its_args_and_the_fire_info(host, key):
    id = output(call("planner", "schedule_after", key, 1, "record", "tea", {"cups": 2}))
    [run] = eventually(lambda: runs(key), timeout=15)
    assert (run["action"], run["args"]) == ("record", ["tea", {"cups": 2}])
    fire = run["fire"]
    assert (fire["kind"], fire["id"], fire["name"]) == ("at", id, None)
    assert fire["fired_at"] >= fire["scheduled_at"]


def test_at_runs_the_action_at_a_unix_time(host, key):
    when = time.time() + 1
    output(call("planner", "schedule_at", key, when, "record", "at"))
    [run] = eventually(lambda: runs(key), timeout=15)
    assert run["args"] == ["at"]
    assert run["at"] >= when - 0.1
    assert abs(run["fire"]["scheduled_at"] - when) < 0.01


def test_get_and_list_show_a_pending_schedule_and_get_gives_none_after_it_ran(host, key):
    later = output(call("planner", "schedule_after", key, 60, "record", "later"))
    soon = output(call("planner", "schedule_after", key, 1, "record", "soon"))
    pending = output(call("planner", "get_schedule", key, later))
    assert (pending["id"], pending["action"], pending["args"]) == (later, "record", ["later"])
    assert abs(pending["run_at"] - (time.time() + 60)) < 5
    listed = output(call("planner", "list_schedules", key))
    assert sorted(info["id"] for info in listed) == sorted([later, soon])
    eventually(lambda: runs(key), timeout=15)
    assert output(call("planner", "get_schedule", key, soon)) is None
    assert [info["id"] for info in output(call("planner", "list_schedules", key))] == [later]


def test_a_cancelled_schedule_never_runs(host, key):
    id = output(call("planner", "schedule_after", key, 2, "record", "cancelled"))
    assert output(call("planner", "cancel_schedule", key, id)) is True
    time.sleep(4)
    assert runs(key) == []
    assert output(call("planner", "cancel_schedule", key, id)) is False


def test_a_client_call_of_a_scheduled_action_sees_no_fire_info(host, key):
    output(call("planner", "record", key, "client"))
    [run] = runs(key)
    assert (run["args"], run["fire"]) == (["client"], None)


def test_a_schedule_wakes_the_actor_it_was_set_on_after_it_slept(host, key):
    output(call("sleepy_planner", "schedule_after", key, 4, "record", "after sleep"))
    output(call("sleepy_planner", "request_sleep", key))
    slept_at = time.time()
    # Any request wakes the actor, so send none until the schedule had time to run.
    time.sleep(7)
    read_at = time.time()
    [run] = runs(key, "sleepy_planner")
    assert run["args"] == ["after sleep"]
    assert run["at"] < read_at
    woken = [at for at in output(call("sleepy_planner", "wakes", key)) if at > slept_at]
    assert woken and woken[0] < run["at"]


def test_a_one_shot_whose_action_raises_runs_once_and_is_not_retried(host, key):
    id = output(call("planner", "schedule_after", key, 1, "fail", "boom"))
    eventually(lambda: runs(key), timeout=15)
    time.sleep(3)
    assert [run["args"] for run in runs(key)] == [["boom"]]
    assert output(call("planner", "get_schedule", key, id)) is None


def test_a_schedule_past_max_schedules_fails_until_one_is_cancelled(host, key):
    def schedule():
        return output(call("capped_planner", "try_schedule_after", key, 60))

    first, second = schedule(), schedule()
    assert isinstance(first, str) and isinstance(second, str)
    assert schedule() == ["schedule", "max_schedules_exceeded"]
    assert output(call("capped_planner", "cancel_schedule", key, first)) is True
    assert isinstance(schedule(), str)
