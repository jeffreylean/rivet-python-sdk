import json
import urllib.request

import pytest
from gateway import BASE_URL, TOKEN, call, fetch

HOST_SCRIPT = "appearance_host.py"
INSPECTOR_TOKEN = "python-sdk-inspector-token"
"""The token appearance_host.py gives Rivet's inspector."""
ENGINE_DROPS = (
    "Rivet engine 3.1.4 keeps the actor names a host sends and drops their display name and icon"
)


def output(response):
    status, body = response
    assert status == 200, body
    return body["output"]


def listed_names():
    """What the engine lists for each actor name of the namespace."""
    request = urllib.request.Request(
        f"{BASE_URL}/actors/names?namespace=default", headers={"x-rivet-token": TOKEN}
    )
    with urllib.request.urlopen(request, timeout=60) as response:
        return json.loads(response.read())["names"]


def test_engine_3_1_4_lists_the_actor_name_without_its_display_name_and_icon(host, key):
    output(call("showcase", "ping", key))
    assert listed_names()["showcase"] == {"metadata": {}}


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=ENGINE_DROPS)
def test_the_engine_lists_the_display_name_and_icon_of_the_actor_name(host, key):
    output(call("showcase", "ping", key))
    metadata = listed_names()["showcase"]["metadata"]
    assert (metadata.get("name"), metadata.get("icon")) == ("Show Case", "🎪")


def test_the_inspector_lists_the_action_names(host, key):
    status, _, body = fetch(
        "showcase", key, "/inspector/rpcs", headers={"authorization": f"Bearer {INSPECTOR_TOKEN}"}
    )
    assert status == 200, body
    assert sorted(json.loads(body)["rpcs"]) == ["getCount", "ping", "requests"]


def test_a_request_under_inspector_without_the_token_does_not_reach_on_request(host, key):
    status, _, body = fetch("showcase", key, "/inspector/rpcs")
    assert status == 401, body
    status, _, body = fetch("showcase", key, "/hello")
    assert status == 200, body
    assert output(call("showcase", "requests", key)) == ["/hello"]


def test_the_inspector_serves_the_files_of_the_actors_own_tab(host, key):
    status, headers, body = fetch("showcase", key, "/inspector/custom-tabs/notes/")
    assert status == 200, body
    assert headers["content-type"] == "text/html; charset=utf-8"
    assert b"The notes tab of appearance_host.py." in body
    status, _, body = fetch("showcase", key, "/inspector/custom-tabs/other/")
    assert status == 404, body
    assert json.loads(body)["code"] == "custom_tab_not_found"


def test_the_inspector_runs_an_action_through_the_connection_hooks_with_no_params(host, key):
    status, _, body = fetch(
        "guarded",
        key,
        "/inspector/action/seen",
        method="POST",
        headers={"authorization": f"Bearer {INSPECTOR_TOKEN}", "content-type": "application/json"},
        body=json.dumps({"args": []}).encode(),
    )
    error = json.loads(body)
    assert (status, error["group"], error["code"]) == (500, "user", "members_only"), body
    member = {"token": "member"}
    assert output(call("guarded", "seen", key, params=member)) == [None, member]
