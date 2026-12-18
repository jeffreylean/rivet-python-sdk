from gateway import call

HOST_SCRIPT = "sql_host.py"


def test_counter_persists_across_a_host_restart(host, key):
    assert call("counter", "increment", key, 2) == (200, {"output": 2})
    host.restart()
    assert call("counter", "increment", key, 3) == (200, {"output": 5})


def test_counter_rejects_a_non_positive_amount_with_a_user_error(host, key):
    status, body = call("counter", "increment", key, 0)
    assert status == 400
    assert (body["group"], body["code"], body["metadata"]) == ("user", "bad_amount", {"amount": 0})


def test_a_transaction_that_raises_leaves_no_row(host, key):
    status, body = call("notes", "add_then_fail", key, "ghost")
    assert (status, body["code"]) == (400, "rolled_back")
    assert call("notes", "count", key, "ghost") == (200, {"output": 0})


def test_insert_reports_changes_and_last_insert_row_id(host, key):
    assert call("notes", "add", key, "first") == (200, {"output": [1, 1]})
    assert call("notes", "add", key, "second") == (200, {"output": [1, 2]})


def test_bytes_none_float_and_text_round_trip(host, key):
    status, body = call("notes", "round_trip", key, "00ff10", 2.5, "héllo")
    assert status == 200
    assert body["output"] == {
        "types": ["bytes", "NoneType", "float", "str"],
        "values": ["00ff10", None, 2.5, "héllo"],
    }


def test_a_failing_on_migrate_fails_the_call_instead_of_hanging(host, key):
    status, body = call("broken", "ping", key)
    assert status != 200
    assert "code" in body
