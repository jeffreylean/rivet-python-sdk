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


def test_named_bindings_round_trip_bytes_a_number_and_text(host, key):
    assert call("notes", "named_round_trip", key, "00ff10", 2.5, "héllo") == (
        200,
        {"output": ["00ff10", 2.5, "héllo", "héllo"]},
    )


def test_a_name_inside_a_string_literal_or_a_comment_is_not_a_parameter(host, key):
    assert call("notes", "named_beside_a_literal_and_a_comment", key, "joe") == (
        200,
        {"output": {"link": "mailto:joe", "text": "joe"}},
    )


def test_a_failing_on_migrate_fails_the_call_instead_of_hanging(host, key):
    status, body = call("broken", "ping", key)
    assert status != 200
    assert "code" in body


def test_a_sql_error_is_500_internal_error_without_its_text(host, key):
    status, body = call("notes", "select_from_missing_table", key)
    assert (status, body["code"]) == (500, "internal_error")
    assert "table_7f3a" not in str(body)


def test_sql_with_two_statements_is_refused(host, key):
    status, body = call("notes", "two_statements", key)
    assert (status, body["code"]) == (500, "internal_error")
    assert call("notes", "count", key, "anything") == (200, {"output": 0})


def test_a_script_runs_every_statement(host, key):
    assert call("notes", "script_then_read", key) == (200, {"output": ["first", "second"]})
    assert call("notes", "has_table", key, "note_tags") == (200, {"output": 1})


def test_a_failing_script_keeps_the_statements_before_the_failure(host, key):
    status, body = call("notes", "script_that_fails_at_its_second_statement", key)
    assert (status, body["code"]) == (500, "internal_error")
    # Not yet measured: this assumes that core's exec, outside a transaction, commits each
    # statement on its own, so the first insert stays.
    assert call("notes", "count", key, "kept") == (200, {"output": 1})


def test_a_script_in_a_transaction_that_raises_leaves_nothing(host, key):
    status, body = call("notes", "script_then_fail", key)
    assert (status, body["code"]) == (400, "rolled_back")
    assert call("notes", "count", key, "ghost") == (200, {"output": 0})
    assert call("notes", "has_table", key, "ghosts") == (200, {"output": 0})
