from __future__ import annotations

import pytest

from rivetkit import RivetError, UserError


def test_user_error_defaults():
    error = UserError("nope")
    assert (error.group, error.code, error.message, error.metadata) == (
        "user",
        "user_error",
        "nope",
        None,
    )
    assert str(error) == "nope"


@pytest.mark.parametrize("metadata", [{"tags": {1, 2}}, {"ratio": float("nan")}, object()])
def test_metadata_that_is_not_json_fails_where_the_error_is_built(metadata):
    with pytest.raises(TypeError, match="JSON-serializable"):
        UserError("nope", metadata=metadata)
    with pytest.raises(TypeError, match="JSON-serializable"):
        RivetError("auth", "forbidden", "nope", metadata=metadata)
