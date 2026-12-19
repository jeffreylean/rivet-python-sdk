"""Where a registry serves: the settings given in code, then the environment, resolved as
RivetKit for TypeScript's registry config resolves them."""

from __future__ import annotations

import asyncio
import logging
import types

import pytest
from fakes import FakeNativeRegistry

from rivetkit import Registry, RivetError
from rivetkit._serve_config import ServeSettings


def resolve(env=None, **settings):
    return ServeSettings(**settings).resolve(env or {})


def test_no_endpoint_outside_production_starts_a_local_engine_with_the_default_credentials():
    config = resolve()
    assert (config.endpoint, config.engine_spawn) == ("http://127.0.0.1:6420", True)
    assert (config.token, config.namespace, config.pool_name) == ("default", "default", "default")
    assert (config.version, config.version_source) == (1, "default")
    assert (config.start_services, config.engine_auto_download) == (False, False)


def test_an_endpoint_connects_without_starting_an_engine():
    config = resolve(endpoint="https://ns:tok@rivet.example.com/base")
    assert (config.endpoint, config.engine_spawn) == ("https://rivet.example.com/base", False)
    assert (config.namespace, config.token) == ("ns", "tok")


def test_a_remote_endpoint_without_a_token_has_none():
    assert resolve(endpoint="https://rivet.example.com").token is None


def test_settings_in_code_win_over_the_environment():
    env = {
        "RIVET_ENDPOINT": "https://env.example.com",
        "RIVET_TOKEN": "env-token",
        "RIVET_NAMESPACE": "env-ns",
        "RIVET_POOL": "env-pool",
        "RIVET_NODE_VERSION": "7",
    }
    config = resolve(
        env,
        endpoint="https://code.example.com",
        token="code-token",
        namespace="code-ns",
        pool_name="code-pool",
        version=9,
    )
    assert (config.endpoint, config.token, config.namespace) == (
        "https://code.example.com",
        "code-token",
        "code-ns",
    )
    assert (config.pool_name, config.version, config.version_source) == ("code-pool", 9, "code")


def test_the_environment_fills_what_code_leaves_out():
    env = {
        "RIVET_ENDPOINT": "https://env.example.com",
        "RIVET_TOKEN": "env-token",
        "RIVET_NAMESPACE": "env-ns",
        "RIVET_POOL": "env-pool",
        "RIVET_NODE_VERSION": "7",
    }
    config = resolve(env)
    assert (config.endpoint, config.token, config.namespace, config.pool_name) == (
        "https://env.example.com",
        "env-token",
        "env-ns",
        "env-pool",
    )
    assert (config.version, config.version_source) == (7, "environment")


def test_rivet_engine_comes_before_rivet_endpoint():
    env = {"RIVET_ENGINE": "https://engine.example.com", "RIVET_ENDPOINT": "https://x.example"}
    assert resolve(env).endpoint == "https://engine.example.com"


def test_rivet_envoy_version_is_the_old_name_of_rivet_node_version():
    assert resolve({"RIVET_ENVOY_VERSION": "3"}).version == 3
    assert resolve({"RIVET_NODE_VERSION": "4", "RIVET_ENVOY_VERSION": "3"}).version == 4


@pytest.mark.parametrize(
    "settings, env, message",
    [
        ({"endpoint": "https://ns@h.example", "namespace": "x"}, {}, "namespace both"),
        ({"endpoint": "https://ns:t@h.example"}, {"RIVET_TOKEN": "x"}, "token both"),
        ({"endpoint": "ftp://h.example"}, {}, "invalid endpoint"),
        ({"endpoint": "https://h.example", "start_engine": True}, {}, "start_engine and endpoint"),
        ({}, {"RIVET_ENDPOINT": "https://h.example", "RIVET_RUN_ENGINE": "1"}, "start_engine"),
        ({}, {"RIVET_RUN_ENGINE_PORT": "http"}, "RIVET_RUN_ENGINE_PORT"),
        ({}, {"RIVET_RUN_ENGINE_PORT": "70000"}, "RIVET_RUN_ENGINE_PORT"),
        ({}, {"RIVET_NODE_VERSION": "v2"}, "RIVET_NODE_VERSION"),
        ({}, {"RIVETKIT_RUNTIME_MODE": "serverless"}, "serverless is disabled in this version"),
        ({}, {"RIVETKIT_RUNTIME_MODE": "lambda"}, 'must be "node" or "serverless"; got "lambda"'),
    ],
)
def test_invalid_or_conflicting_settings_raise_value_error(settings, env, message):
    with pytest.raises(ValueError, match=message):
        resolve(env, **settings)


@pytest.mark.parametrize("mode", ["node", "envoy"])
def test_the_node_runtime_modes_serve(mode):
    assert resolve({"RIVETKIT_RUNTIME_MODE": mode}).engine_spawn


def test_start_engine_starts_one_at_its_host_and_port():
    config = resolve({"RIVET_RUN_ENGINE": "1", "RIVET_RUN_ENGINE_PORT": "7420"})
    assert (config.endpoint, config.engine_spawn, config.engine_port) == (
        "http://127.0.0.1:7420",
        True,
        7420,
    )
    config = resolve(engine_host="::1", engine_port=6500)
    assert (config.endpoint, config.engine_host) == ("http://[::1]:6500", "::1")
    assert config.token == "default"


def test_production_without_an_endpoint_raises_endpoint_not_configured():
    with pytest.raises(RivetError) as raised:
        resolve({"NODE_ENV": "production"})
    assert (raised.value.group, raised.value.code) == ("native", "endpoint_not_configured")


def test_production_with_an_endpoint_or_start_engine_serves():
    production = {"NODE_ENV": "production"}
    assert not resolve(production, endpoint="https://h.example").engine_spawn
    assert resolve({**production, "RIVET_RUN_ENGINE": "1"}).engine_spawn


@pytest.mark.parametrize(
    "settings, env, starts",
    [
        # No Python package ships Services, so the default needs a binary.
        ({}, {}, False),
        ({}, {"RIVET_SERVICES_BINARY": "/bin/services"}, True),
        ({}, {"RIVET_SERVICES_BINARY": "/bin/services", "RIVET_RUN_SERVICES": "0"}, False),
        ({"endpoint": "https://h.example"}, {"RIVET_SERVICES_BINARY": "/bin/services"}, False),
        ({}, {"RIVET_RUN_SERVICES": "1"}, True),
        ({"start_services": False}, {"RIVET_RUN_SERVICES": "1"}, False),
    ],
)
def test_services_start_with_a_managed_local_engine_by_default(settings, env, starts):
    assert resolve(env, **settings).start_services is starts


def test_binary_paths_and_auto_download_come_from_the_environment():
    env = {
        "RIVET_ENGINE_BINARY_PATH": "/bin/engine",
        "RIVET_SERVICES_BINARY": "/bin/services",
        "RIVETKIT_ENGINE_AUTO_DOWNLOAD": "yes",
    }
    config = resolve(env)
    assert (config.engine_binary_path, config.services_binary_path) == (
        "/bin/engine",
        "/bin/services",
    )
    assert config.engine_auto_download


def test_resolve_local_ignores_the_endpoint_settings_and_variables():
    env = {
        "RIVET_ENDPOINT": "https://ns:tok@prod.example.com",
        "RIVET_NAMESPACE": "prod",
        "RIVET_POOL": "prod-pool",
        "NODE_ENV": "production",
        "RIVET_RUN_ENGINE_PORT": "7420",
    }
    config = ServeSettings(endpoint="https://code.example.com", token="t").resolve_local("p1", env)
    assert (config.endpoint, config.engine_spawn) == ("http://127.0.0.1:7420", True)
    assert (config.token, config.namespace, config.pool_name) == ("default", "default", "p1")


@pytest.mark.parametrize(
    "settings, error",
    [
        ({"endpoint": 5}, TypeError),
        ({"start_engine": "yes"}, TypeError),
        ({"version": -1}, ValueError),
        ({"version": 2**32}, ValueError),
        ({"version": 1.0}, TypeError),
        ({"engine_port": 0}, ValueError),
        ({"engine_port": True}, TypeError),
    ],
)
def test_registry_rejects_settings_of_the_wrong_type_or_range_at_once(settings, error):
    with pytest.raises(error, match=next(iter(settings))):
        Registry(**settings)


class NativeRegistry(FakeNativeRegistry):
    """Records the config `serve()` got, and serves nothing."""

    configs: list = []

    async def serve(self, config, on_active_actor_count):
        self.configs.append(config)


@pytest.fixture
def native(monkeypatch):
    NativeRegistry.configs = []
    monkeypatch.setattr("rivetkit.registry._native", types.SimpleNamespace(Registry=NativeRegistry))
    for name in ("NODE_ENV", "RIVET_ENDPOINT", "RIVET_ENGINE", "RIVET_NODE_VERSION"):
        monkeypatch.delenv(name, raising=False)
    return NativeRegistry


def test_serve_reads_the_environment_set_after_the_registry_was_made(native, monkeypatch):
    registry = Registry(pool_name="mine")
    monkeypatch.setenv("RIVET_ENDPOINT", "https://later.example.com")
    asyncio.run(registry.serve())
    [config] = native.configs
    assert (config.endpoint, config.pool_name) == ("https://later.example.com", "mine")


def test_serve_in_production_without_an_endpoint_raises_before_serving(native, monkeypatch):
    monkeypatch.setenv("NODE_ENV", "production")
    with pytest.raises(RivetError, match="registry endpoint is required"):
        asyncio.run(Registry().serve())
    assert native.configs == []


def test_serve_logs_an_error_when_the_version_defaulted_in_production(native, monkeypatch, caplog):
    monkeypatch.setenv("NODE_ENV", "production")
    with caplog.at_level(logging.INFO, logger="rivetkit"):
        asyncio.run(Registry(endpoint="https://h.example").serve())
        asyncio.run(Registry(endpoint="https://h.example", version=2).serve())
    errors = [r for r in caplog.records if r.levelno == logging.ERROR]
    assert len(errors) == 1
    assert "node version defaulted" in errors[0].getMessage()
    started = [r for r in caplog.records if r.getMessage() == "starting rivetkit envoy"]
    assert [(r.envoy_version, r.envoy_version_source) for r in started] == [
        (1, "default"),
        (2, "code"),
    ]


def test_serve_outside_production_does_not_log_the_version_error(native, caplog):
    with caplog.at_level(logging.INFO, logger="rivetkit"):
        asyncio.run(Registry(endpoint="https://h.example").serve())
    assert not [r for r in caplog.records if r.levelno == logging.ERROR]
