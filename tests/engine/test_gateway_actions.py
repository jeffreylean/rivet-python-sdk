from gateway import call

HOST_SCRIPT = "actions_host.py"


def test_action_returns_its_value(host, key):
    assert call("echo", "double", key, 21) == (200, {"output": 42})


def test_async_action_returns_its_value(host, key):
    assert call("echo", "greet", key, "rivet") == (200, {"output": "hello rivet"})


def test_wire_name_override(host, key):
    assert call("echo", "getCalls", key) == (200, {"output": 0})


def test_unknown_action_is_404_action_not_found(host, key):
    status, body = call("echo", "missing", key)
    assert status == 404
    assert (body["group"], body["code"]) == ("actor", "action_not_found")


def test_user_error_is_400_with_code_and_metadata(host, key):
    status, body = call("echo", "refuse", key, -3)
    assert status == 400
    assert (body["group"], body["code"]) == ("user", "bad_amount")
    assert body["message"] == "amount must be positive"
    assert body["metadata"] == {"amount": -3}


def test_plain_exception_is_500_internal_error_without_its_text(host, key):
    status, body = call("echo", "explode", key)
    assert status == 500
    assert (body["group"], body["code"]) == ("rivetkit", "internal_error")
    assert body["message"] == "An internal error occurred"
    assert "secret-detail-7f3a" not in str(body)


def test_two_keys_do_not_share_in_memory_fields(host, key):
    other = key + "-other"
    assert call("echo", "bump", key) == (200, {"output": 1})
    assert call("echo", "bump", key) == (200, {"output": 2})
    assert call("echo", "bump", other) == (200, {"output": 1})
    assert call("echo", "getCalls", key) == (200, {"output": 2})
