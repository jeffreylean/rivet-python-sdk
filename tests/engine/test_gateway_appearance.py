"""The display name, the icon and the action list of an actor, against a real engine."""

import json
import urllib.request

from gateway import BASE_URL, TOKEN, call, eventually, fetch

HOST_SCRIPT = "appearance_host.py"
INSPECTOR_TOKEN = "python-sdk-inspector-token"
"""The token appearance_host.py gives Rivet's inspector."""


def output(response):
    status, body = response
    assert status == 200, body
    return body["output"]


def name_metadata(name):
    """The metadata the engine lists for actor name `name`, or None."""
    request = urllib.request.Request(
        f"{BASE_URL}/actors/names?namespace=default", headers={"x-rivet-token": TOKEN}
    )
    with urllib.request.urlopen(request, timeout=60) as response:
        names = json.loads(response.read())["names"]
    return names.get(name, {}).get("metadata")


def test_the_engine_lists_the_display_name_and_icon_of_the_actor_name(host, key):
    output(call("showcase", "ping", key))
    metadata = eventually(lambda: name_metadata("showcase"))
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
