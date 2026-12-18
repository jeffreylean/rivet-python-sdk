from __future__ import annotations

import pytest

from rivetkit import Actor, Registry, action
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
