"""Policy tests for replacing the serving table (no database needed)."""

from __future__ import annotations

import pytest

from cnpj_pipeline.load import replacement_allowed


@pytest.mark.parametrize(
    ("previous", "complete", "allow_partial", "expected"),
    [
        # A complete build can always replace the table.
        (True, True, False, True),
        (None, True, False, True),
        (False, True, False, True),
        # A partial build may replace a partial or unknown table.
        (None, False, False, True),
        (False, False, False, True),
        # A partial build must not replace a complete table, unless allowed.
        (True, False, False, False),
        (True, False, True, True),
    ],
)
def test_replacement_policy(
    previous: bool | None, complete: bool, allow_partial: bool, expected: bool
) -> None:
    assert replacement_allowed(previous, complete, allow_partial) is expected
