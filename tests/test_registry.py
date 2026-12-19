from __future__ import annotations

import importlib.metadata
import types
from datetime import timedelta

import pytest

from rivetkit import Actor, ActorOptions, Registry, action
from rivetkit.actor import define_actor


def register(cls):
    Registry().register("actor", cls)


def test_register_accepts_a_valid_actor():
    class Fine(Actor):
        @action
        def ping(self):
            return "pong"

        @action(name="getCount")
        async def get_count(self):
            return 0

    register(Fine)


def test_register_rejects_a_class_that_is_not_an_actor():
    class NotAnActor:
        pass

    with pytest.raises(TypeError):
        register(NotAnActor)


@pytest.mark.parametrize("attr", ["_private", "on_migrate", "on_custom"])
def test_register_rejects_an_action_on_a_reserved_name(attr):
    def method(self):
        return None

    cls = type("Reserved", (Actor,), {attr: action(method)})
    with pytest.raises(ValueError, match=attr):
        register(cls)


def test_register_rejects_two_actions_with_one_wire_name():
    class Clash(Actor):
        @action
        def ping(self):
            return 1

        @action(name="ping")
        def other(self):
            return 2

    with pytest.raises(ValueError, match="ping"):
        register(Clash)


def test_register_rejects_a_duplicate_actor_name():
    class Fine(Actor):
        pass

    registry = Registry()
    registry.register("actor", Fine)
    with pytest.raises(ValueError):
        registry.register("actor", Fine)


def test_action_name_must_be_a_non_empty_string():
    with pytest.raises(TypeError):
        action(name="")


def test_inherited_actions_count_and_overrides_without_the_marker_drop_them():
    class Base(Actor):
        @action
        def ping(self):
            return 1

        @action
        def pong(self):
            return 2

    class Child(Base):
        def pong(self):
            return 3

    assert dict(define_actor("child", Child).actions) == {"ping": "ping"}


def test_options_default_to_core_defaults_and_the_node_adapter_limits():
    options = ActorOptions()
    assert (options.sleep_timeout, options.sleep_grace_period) == (None, None)
    assert (options.on_migrate_timeout, options.action_timeout) == (30.0, 60.0)
    assert (options.on_before_connect_timeout, options.on_connect_timeout) == (5.0, 5.0)
    assert options.max_schedules == 1000


LIMITS = ["on_migrate_timeout", "action_timeout", "on_before_connect_timeout", "on_connect_timeout"]


@pytest.mark.parametrize("option", ["sleep_timeout", "sleep_grace_period", *LIMITS])
@pytest.mark.parametrize(
    "value, error",
    [
        (0, ValueError),
        (-1, ValueError),
        (float("inf"), ValueError),
        (float("nan"), ValueError),
        # Core takes each option as a u32 count of milliseconds.
        (4_294_967.296, ValueError),
        (timedelta(0), ValueError),
        (timedelta(seconds=-1), ValueError),
        (timedelta(milliseconds=4_294_967_296), ValueError),
        ("5", TypeError),
        (True, TypeError),
    ],
)
def test_options_must_be_finite_numbers_greater_than_zero(option, value, error):
    with pytest.raises(error, match=option):
        ActorOptions(**{option: value})


@pytest.mark.parametrize(
    "value, error",
    [
        (-1, ValueError),
        # Core takes the limit as a u32.
        (2**32, ValueError),
        (1.0, TypeError),
        ("5", TypeError),
        (True, TypeError),
        (None, TypeError),
    ],
)
def test_max_schedules_is_a_whole_number_core_can_hold(value, error):
    assert ActorOptions(max_schedules=0).max_schedules == 0
    with pytest.raises(error, match="max_schedules"):
        ActorOptions(max_schedules=value)


@pytest.mark.parametrize("value", [None, 1, "yes"])
def test_can_hibernate_websocket_must_be_a_bool(value):
    assert ActorOptions().can_hibernate_websocket is False
    with pytest.raises(TypeError, match="can_hibernate_websocket"):
        ActorOptions(can_hibernate_websocket=value)


@pytest.mark.parametrize("option", LIMITS)
def test_options_with_a_limit_of_their_own_cannot_be_none(option):
    with pytest.raises(TypeError, match=option):
        ActorOptions(**{option: None})


@pytest.mark.parametrize("option", ["name", "icon"])
@pytest.mark.parametrize("value, error", [("", ValueError), (7, TypeError), (b"x", TypeError)])
def test_name_and_icon_are_strings_that_are_not_empty(option, value, error):
    assert getattr(ActorOptions(**{option: "Chat 💬"}), option) == "Chat 💬"
    assert getattr(ActorOptions(), option) is None
    with pytest.raises(error, match=option):
        ActorOptions(**{option: value})


class Fine(Actor):
    @action
    def ping(self):
        return "pong"

    @action(name="getCount")
    def zz_get_count(self):
        return 0

    @action
    def add(self, amount):
        return amount


def test_register_hands_core_the_options_and_the_sorted_action_names(monkeypatch):
    registered = {}

    class NativeRegistry:
        def register(self, name, entry, **options):
            registered[name] = options

    monkeypatch.setattr("rivetkit.registry._native", types.SimpleNamespace(Registry=NativeRegistry))
    registry = Registry()
    registry.register("defaults", Fine)
    registry.register(
        "tuned",
        Fine,
        options=ActorOptions(
            sleep_timeout=1,
            sleep_grace_period=2.5,
            on_migrate_timeout=0.0001,
            action_timeout=90,
            on_before_connect_timeout=0.25,
            on_connect_timeout=7,
            max_schedules=0,
            can_hibernate_websocket=True,
            name="Tuned",
            icon="gauge",
        ),
    )
    assert registered == {
        # Unset options stay unset, so core keeps its own defaults.
        "defaults": {
            "sleep_timeout_ms": None,
            "sleep_grace_period_ms": None,
            "on_migrate_timeout_ms": 30_000,
            "action_timeout_ms": 60_000,
            "on_before_connect_timeout_ms": 5_000,
            "on_connect_timeout_ms": 5_000,
            "max_schedules": 1000,
            "max_incoming_message_size": 65_536,
            "max_outgoing_message_size": 1_048_576,
            "can_hibernate_websocket": False,
            "display_name": None,
            "icon": None,
            "actions": ["add", "getCount", "ping"],
        },
        "tuned": {
            "sleep_timeout_ms": 1_000,
            "sleep_grace_period_ms": 2_500,
            "on_migrate_timeout_ms": 1,
            "action_timeout_ms": 90_000,
            "on_before_connect_timeout_ms": 250,
            "on_connect_timeout_ms": 7_000,
            "max_schedules": 0,
            "max_incoming_message_size": 65_536,
            "max_outgoing_message_size": 1_048_576,
            "can_hibernate_websocket": True,
            "display_name": "Tuned",
            "icon": "gauge",
            "actions": ["add", "getCount", "ping"],
        },
    }


def test_timedelta_options_keep_their_value_and_reach_core_in_milliseconds(monkeypatch):
    registered = {}

    class NativeRegistry:
        def register(self, name, entry, **options):
            registered.update(options)

    monkeypatch.setattr("rivetkit.registry._native", types.SimpleNamespace(Registry=NativeRegistry))
    options = ActorOptions(
        sleep_timeout=timedelta(minutes=5),
        sleep_grace_period=timedelta(seconds=20),
        on_migrate_timeout=timedelta(milliseconds=1),
        action_timeout=timedelta(minutes=2),
        on_before_connect_timeout=timedelta(seconds=3),
        on_connect_timeout=timedelta(milliseconds=4_294_967_295),
    )
    assert options.action_timeout == timedelta(minutes=2)
    Registry().register("tuned", Fine, options=options)
    assert {key: value for key, value in registered.items() if key.endswith("_ms")} == {
        "sleep_timeout_ms": 300_000,
        "sleep_grace_period_ms": 20_000,
        "on_migrate_timeout_ms": 1,
        "action_timeout_ms": 120_000,
        "on_before_connect_timeout_ms": 3_000,
        "on_connect_timeout_ms": 4_294_967_295,
    }


def test_the_registry_message_sizes_go_to_every_actor(monkeypatch):
    sizes = []

    class NativeRegistry:
        def register(self, name, entry, **options):
            sizes.append(
                (name, options["max_incoming_message_size"], options["max_outgoing_message_size"])
            )

    monkeypatch.setattr("rivetkit.registry._native", types.SimpleNamespace(Registry=NativeRegistry))
    registry = Registry(max_incoming_message_size=1, max_outgoing_message_size=2**32 - 1)
    registry.register("a", Fine)
    registry.register("b", Fine, ActorOptions(action_timeout=1))
    assert sizes == [("a", 1, 2**32 - 1), ("b", 1, 2**32 - 1)]


@pytest.mark.parametrize("name", ["max_incoming_message_size", "max_outgoing_message_size"])
@pytest.mark.parametrize("value, error", [(-1, ValueError), (2**32, ValueError), (1.5, TypeError)])
def test_message_sizes_are_whole_numbers_core_can_hold(name, value, error):
    with pytest.raises(error, match=name):
        Registry(**{name: value})


def test_the_native_registry_accepts_every_option():
    options = ActorOptions(
        sleep_timeout=1,
        sleep_grace_period=2,
        on_migrate_timeout=3,
        action_timeout=4,
        on_before_connect_timeout=5,
        on_connect_timeout=4_294_967.295,
        max_schedules=2**32 - 1,
        can_hibernate_websocket=True,
        name="Fine",
        icon="🙂",
    )
    Registry().register("actor", Fine, options=options)


def test_register_rejects_options_that_are_not_actor_options():
    with pytest.raises(TypeError, match="ActorOptions"):
        Registry().register("actor", Fine, options={"action_timeout": 5})


def test_health_of_a_registry_that_never_served_is_503_not_started():
    response = Registry().health()
    assert response.status == 503
    assert response.headers["content-type"] == "application/json"
    assert response.json() == {
        "status": "not_started",
        "runtime": "rivetkit",
        "version": importlib.metadata.version("rivetkit"),
    }


def test_health_of_a_registry_told_to_shut_down_is_shutting_down():
    registry = Registry()
    registry.shutdown()
    response = registry.health()
    assert (response.status, response.json()["status"]) == (503, "shutting_down")


@pytest.mark.parametrize(
    "word, status",
    [
        ("ok", 200),
        ("not_started", 503),
        ("starting", 503),
        ("engine_ping_stale", 503),
        ("shutting_down", 503),
        ("shut_down", 503),
    ],
)
def test_health_is_200_only_while_ok(monkeypatch, word, status):
    class NativeRegistry:
        def health(self):
            return word

    monkeypatch.setattr("rivetkit.registry._native", types.SimpleNamespace(Registry=NativeRegistry))
    response = Registry().health()
    assert (response.status, response.json()["status"]) == (status, word)


def test_prometheus_metrics_are_the_process_metrics_as_text():
    response = Registry().prometheus_metrics()
    assert response.status == 200
    assert response.headers["content-type"].startswith("text/plain")
    assert "rivetkit_info" in response.text()
