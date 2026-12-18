"""Recurring jobs against a real engine."""

import time

from gateway import call, eventually

HOST_SCRIPT = "cron_host.py"


def output(response):
    status, body = response
    assert status == 200, body
    return body["output"]


def jobs(action, key, *args):
    return output(call("jobs", action, key, *args))


def finished(key, name):
    """The job's finished runs, newest first. Core records a run as `running` first."""
    return [fire for fire in jobs("history", key, name) if fire["result"] != "running"]


def test_every_shows_its_job_and_runs_it_with_its_args_and_fire_info(host, key):
    before = time.time()
    jobs("every", key, "tick", 5, "record", "tea", 2)
    job = jobs("get", key, "tick")
    assert (job["kind"], job["action"], job["args"], job["interval"]) == (
        "every",
        "record",
        ["tea", 2],
        5.0,
    )
    # Core's clock reads whole milliseconds.
    assert before + 4.99 <= job["next_run_at"] <= time.time() + 5
    time.sleep(7)
    [run] = jobs("runs", key)
    assert run["args"] == ["tea", 2]
    assert (run["fire"]["kind"], run["fire"]["name"]) == ("every", "tick")
    assert eventually(lambda: finished(key, "tick"), timeout=5) == [
        {"action": "record", "result": "ok", "error": None}
    ]
    assert jobs("delete", key, "tick") is True


def test_set_shows_a_cron_job_until_it_is_deleted(host, key):
    jobs("set", key, "daily", "0 9 * * *", "Asia/Tokyo", "record")
    job = jobs("get", key, "daily")
    assert (job["kind"], job["expression"], job["timezone"], job["interval"]) == (
        "cron",
        "0 9 * * *",
        "Asia/Tokyo",
        None,
    )
    assert job["next_run_at"] > time.time()
    assert [listed["name"] for listed in jobs("list", key)] == ["daily"]
    assert jobs("delete", key, "daily") is True
    assert jobs("get", key, "daily") is None
    assert jobs("delete", key, "daily") is False


def test_every_again_keeps_the_next_run_unless_the_interval_changes(host, key):
    jobs("every", key, "slow", 60, "record", "a")
    first = jobs("get", key, "slow")
    time.sleep(1)
    jobs("every", key, "slow", 60, "record", "b")
    same = jobs("get", key, "slow")
    assert (same["args"], same["next_run_at"]) == (["b"], first["next_run_at"])
    jobs("every", key, "slow", 90, "record", "b")
    assert jobs("get", key, "slow")["next_run_at"] > first["next_run_at"] + 20
    jobs("delete", key, "slow")


def test_a_run_that_raises_a_user_error_leaves_an_error_entry(host, key):
    jobs("every", key, "failing", 5, "fail")
    history = eventually(lambda: finished(key, "failing"), timeout=15)
    assert history[0] == {
        "action": "fail",
        "result": "error",
        "error": ["run_failed", "this run fails"],
    }
    jobs("delete", key, "failing")


def test_a_job_whose_action_does_not_exist_is_deleted_after_its_first_run(host, key):
    jobs("every", key, "ghost", 5, "missing")
    assert jobs("get", key, "ghost") is not None
    eventually(lambda: jobs("get", key, "ghost") is None, timeout=15)


def test_an_interval_under_five_seconds_fails_with_invalid_interval(host, key):
    assert jobs("try_every", key, "fast", 1) == ["schedule", "invalid_interval"]
    assert jobs("get", key, "fast") is None
