from __future__ import annotations

import asyncio
import dataclasses
import importlib.metadata
import types
from datetime import timedelta

import pytest
from fakes import FakeNativeRegistry

from rivetkit import (
    Actor,
    ActorOptions,
    InspectorTab,
    Registry,
    SqliteProfiling,
    SqliteProfilingMetrics,
    action,
)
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


UNSET_SETTINGS = {
    "remote_sqlite": False,
    "sqlite_profiling": None,
    "trace_sample_rate": None,
    "action_trace_sample_rates": {},
    "inspector_tabs": [],
    "hidden_inspector_tabs": [],
}
"""The settings of an actor that sets none, as core gets them."""


def test_register_hands_core_the_options_and_the_sorted_action_names(monkeypatch):
    registered = {}

    class NativeRegistry(FakeNativeRegistry):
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
            **UNSET_SETTINGS,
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
            **UNSET_SETTINGS,
        },
    }


def test_timedelta_options_keep_their_value_and_reach_core_in_milliseconds(monkeypatch):
    registered = {}

    class NativeRegistry(FakeNativeRegistry):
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

    class NativeRegistry(FakeNativeRegistry):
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


def test_the_native_registry_accepts_every_option(tmp_path):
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
        inspector_tabs=[InspectorTab("stats", "Stats", tmp_path, icon="chart")],
        hidden_inspector_tabs=["console"],
        trace_sample_rate=0.5,
        action_trace_sample_rates={"ping": 1},
        sqlite_profiling=SqliteProfiling(
            filter_queries=["SELECT 1"],
            filter_query_fingerprints=["select-0"],
            metrics=SqliteProfilingMetrics(
                **{field.name: True for field in dataclasses.fields(SqliteProfilingMetrics)}
            ),
            # Core's own buckets, so other tests of this process keep them.
            duration_histogram_buckets=[0.01, 0.1, 1.0],
            max_tracked_statement_fingerprints=1,
            max_tracked_transaction_fingerprints=1,
            max_prometheus_series=1,
            max_statements_per_transaction_trace=32,
            max_get_pages_requests_per_trace=16,
            max_transaction_name_bytes=1,
            slow_operation_threshold=0,
            baseline_sample_rate=1,
            max_diagnostic_events_per_minute=1,
            diagnostic_event_queue_capacity=1,
        ),
    )
    Registry(sqlite="remote").register("actor", Fine, options=options)


def recording(monkeypatch):
    """Swaps in a native registry that records what each `register` got, by actor name."""
    registered = {}

    class NativeRegistry(FakeNativeRegistry):
        def register(self, name, entry, **options):
            registered[name] = options

    monkeypatch.setattr("rivetkit.registry._native", types.SimpleNamespace(Registry=NativeRegistry))
    return registered


def test_register_hands_core_the_tabs_the_trace_rates_the_profiling_and_the_sqlite(
    monkeypatch, tmp_path
):
    registered = recording(monkeypatch)
    monkeypatch.chdir(tmp_path)
    (tmp_path / "tab").mkdir()
    options = ActorOptions(
        inspector_tabs=[
            InspectorTab("stats", "Stats", "tab", icon="chart"),
            InspectorTab("more", "More", tmp_path / "tab"),
        ],
        hidden_inspector_tabs={"console", "database"},
        trace_sample_rate=0.25,
        action_trace_sample_rates={"ping": 1, "add": 0.0},
        sqlite_profiling=SqliteProfiling(
            filter_queries=["SELECT 1"],
            metrics=SqliteProfilingMetrics(duration_histogram=False, local_pages=True),
            duration_histogram_buckets=[0.5, 2],
            max_get_pages_requests_per_trace=16,
            slow_operation_threshold=timedelta(milliseconds=250),
            baseline_sample_rate=0.5,
        ),
    )
    Registry(sqlite="remote").register("tuned", Fine, options=options)
    settings = {key: registered["tuned"][key] for key in UNSET_SETTINGS}
    assert settings == {
        "remote_sqlite": True,
        "sqlite_profiling": {
            "filter_queries": ["SELECT 1"],
            "filter_query_fingerprints": [],
            # Only the flags that were set, so core keeps its defaults for the rest.
            "metrics": {"duration_histogram": False, "local_pages": True},
            "duration_histogram_buckets_seconds": [0.5, 2],
            "max_tracked_statement_fingerprints": None,
            "max_tracked_transaction_fingerprints": None,
            "max_prometheus_series": None,
            "max_statements_per_transaction_trace": None,
            "max_get_pages_requests_per_trace": 16,
            "max_transaction_name_bytes": None,
            "slow_operation_threshold_ms": 250,
            "baseline_sample_rate": 0.5,
            "max_diagnostic_events_per_minute": None,
            "diagnostic_event_queue_capacity": None,
        },
        "trace_sample_rate": 0.25,
        "action_trace_sample_rates": {"ping": 1, "add": 0.0},
        # A relative source is taken from the working directory.
        "inspector_tabs": [
            ("stats", "Stats", "chart", str(tmp_path / "tab")),
            ("more", "More", None, str(tmp_path / "tab")),
        ],
        "hidden_inspector_tabs": ["console", "database"],
    }


@pytest.mark.parametrize(
    "source, message", [("missing", "is not a directory"), ("/", "is the filesystem root")]
)
def test_register_refuses_a_tab_whose_source_is_no_directory_of_its_own(tmp_path, source, message):
    (tmp_path / "file").write_text("")
    options = ActorOptions(inspector_tabs=[InspectorTab("stats", "Stats", tmp_path / source)])
    with pytest.raises(ValueError, match=message):
        Registry().register("actor", Fine, options=options)
    options = ActorOptions(inspector_tabs=[InspectorTab("stats", "Stats", tmp_path / "file")])
    with pytest.raises(ValueError, match="is not a directory"):
        Registry().register("actor", Fine, options=options)


def test_register_refuses_a_trace_rate_for_an_action_the_actor_lacks():
    options = ActorOptions(action_trace_sample_rates={"pong": 0.5})
    with pytest.raises(ValueError, match="'pong', which is no action of Fine"):
        Registry().register("actor", Fine, options=options)


@pytest.mark.parametrize("option", ["trace_sample_rate", "action_trace_sample_rates"])
@pytest.mark.parametrize(
    "rate, error",
    [(-0.1, ValueError), (1.5, ValueError), (float("nan"), ValueError), (True, TypeError)],
)
def test_trace_sample_rates_are_numbers_from_0_to_1(option, rate, error):
    value = rate if option == "trace_sample_rate" else {"ping": rate}
    with pytest.raises(error, match=option):
        ActorOptions(**{option: value})


@pytest.mark.parametrize(
    "tab, error",
    [
        (lambda: InspectorTab("a/b", "A", "."), ValueError),
        (lambda: InspectorTab("", "A", "."), ValueError),
        (lambda: InspectorTab("console", "Console", "."), ValueError),
        (lambda: InspectorTab("a", "", "."), ValueError),
        (lambda: InspectorTab("a", "A", ""), ValueError),
        (lambda: InspectorTab("a", "A", ".", icon=""), ValueError),
        (lambda: InspectorTab("a", 7, "."), TypeError),
        (lambda: InspectorTab("a", "A", 7), TypeError),
    ],
)
def test_an_inspector_tab_has_a_custom_id_a_label_and_a_source(tab, error):
    with pytest.raises(error, match="inspector tab"):
        tab()


@pytest.mark.parametrize(
    "option, value, error",
    [
        ("inspector_tabs", [InspectorTab("a", "A", "."), InspectorTab("a", "B", ".")], ValueError),
        ("inspector_tabs", ["a"], TypeError),
        ("inspector_tabs", InspectorTab("a", "A", "."), TypeError),
        ("hidden_inspector_tabs", {"stats"}, ValueError),
        ("hidden_inspector_tabs", "console", TypeError),
        ("action_trace_sample_rates", [("ping", 1)], TypeError),
        ("sqlite_profiling", {"filter_queries": []}, TypeError),
    ],
)
def test_the_tab_rate_and_profiling_options_refuse_other_shapes(option, value, error):
    with pytest.raises(error, match=option):
        ActorOptions(**{option: value})


def test_registry_sqlite_is_local_or_remote():
    with pytest.raises(ValueError, match="sqlite"):
        Registry(sqlite="memory")  # type: ignore[arg-type]


def test_core_refuses_duration_buckets_that_differ_from_another_actors():
    # The first actor sets the process's buckets, unless an earlier test set the same ones.
    registry = Registry()
    registry.register("first", Fine)
    profiling = SqliteProfiling(duration_histogram_buckets=[0.5, 5])
    with pytest.raises(ValueError, match="'second'.*buckets must match across actors"):
        registry.register("second", Fine, options=ActorOptions(sqlite_profiling=profiling))
    # Without the histogram, the buckets do not count.
    profiling = SqliteProfiling(
        duration_histogram_buckets=[0.5, 5], metrics=SqliteProfilingMetrics(duration=False)
    )
    registry.register("third", Fine, options=ActorOptions(sqlite_profiling=profiling))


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
    class NativeRegistry(FakeNativeRegistry):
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


def test_wait_ready_waits_while_the_registry_is_not_serving():
    async def main():
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(Registry().wait_ready(), 0.05)

    asyncio.run(main())


def test_wait_ready_raises_when_serving_ends_before_the_registry_joined():
    async def main():
        # Shut down before serving: core returns before it reaches the engine.
        registry = Registry(endpoint="http://127.0.0.1:9")
        registry.shutdown()
        ready = asyncio.ensure_future(registry.wait_ready())
        await registry.serve()
        with pytest.raises(RuntimeError, match="before it joined"):
            await ready

    asyncio.run(main())


def test_a_registry_serves_once_and_takes_no_actor_after():
    async def main():
        # Shut down before serving: core returns before it reaches the engine.
        registry = Registry(endpoint="http://127.0.0.1:9")
        registry.shutdown()
        await registry.serve()
        with pytest.raises(RuntimeError, match="serves once"):
            await registry.serve()
        with pytest.raises(RuntimeError, match="serves once"):
            registry.register("late", Fine)

    asyncio.run(main())


def test_a_registry_that_does_not_serve_hosts_no_actors():
    assert Registry().active_actor_count() == 0


class CountingNative(FakeNativeRegistry):
    """Serves by reporting `counts` the way the native half does, then returns after `linger`
    seconds."""

    counts: list[int] = []
    linger = 0.0

    async def serve(self, config, on_active_actor_count):
        loop = asyncio.get_running_loop()
        for count in self.counts:
            loop.call_soon_threadsafe(on_active_actor_count, count)
            await asyncio.sleep(0)
        await asyncio.sleep(self.linger)


def counting(monkeypatch, counts, linger=0.0):
    CountingNative.counts, CountingNative.linger = counts, linger
    native = types.SimpleNamespace(Registry=CountingNative)
    monkeypatch.setattr("rivetkit.registry._native", native)
    return Registry(endpoint="https://h.example")


def test_count_callbacks_get_each_count_until_removed(monkeypatch):
    registry = counting(monkeypatch, [0, 2, 1, 0])
    seen, early = [], []
    registry.on_active_actor_count_change(seen.append)
    remove = registry.on_active_actor_count_change(early.append)
    # The same function twice is two callbacks, each removed on its own.
    registry.on_active_actor_count_change(seen.append)

    async def main():
        serving = asyncio.ensure_future(registry.serve())
        while not early:
            await asyncio.sleep(0)
        remove()
        await serving

    asyncio.run(main())
    assert seen == [0, 0, 2, 2, 1, 1, 0, 0]
    assert early == [0]


def test_a_count_callback_that_raises_is_logged_and_the_others_still_run(monkeypatch, caplog):
    registry = counting(monkeypatch, [0, 1])
    seen = []

    def fails(count):
        raise ZeroDivisionError

    registry.on_active_actor_count_change(fails)
    registry.on_active_actor_count_change(seen.append)
    asyncio.run(registry.serve())
    assert seen == [0, 1]
    assert [r.exc_info[0] for r in caplog.records] == [ZeroDivisionError, ZeroDivisionError]


def test_a_count_callback_added_while_serving_gets_the_current_count_first(monkeypatch):
    registry = counting(monkeypatch, [3], linger=0.05)
    seen = []

    async def serve_then_subscribe():
        serving = asyncio.ensure_future(registry.serve())
        while registry._last_active_actor_count is None:
            await asyncio.sleep(0)
        registry.on_active_actor_count_change(seen.append)
        await asyncio.sleep(0)
        await serving

    asyncio.run(serve_then_subscribe())
    assert seen == [3]
