"""Command-line parsing tests (no database, no network)."""

from __future__ import annotations

import pytest

from cnpj_pipeline.cli import _build_parser


@pytest.mark.parametrize(
    "argv",
    [
        ["--all", "run"],
        ["run", "--all"],
    ],
)
def test_global_options_work_before_and_after_subcommand(argv: list[str]) -> None:
    args = _build_parser().parse_args(argv)
    assert args.command == "run"
    assert args.all is True


def test_partitions_after_subcommand_is_kept() -> None:
    args = _build_parser().parse_args(["run", "--partitions", "2,3"])
    assert args.partitions == "2,3"
    assert args.env_file == ".env"


def test_subcommand_does_not_overwrite_earlier_option() -> None:
    args = _build_parser().parse_args(["--partitions", "4", "gold"])
    assert args.partitions == "4"
    assert args.all is False


def test_allow_partial_is_accepted_in_both_positions() -> None:
    before = _build_parser().parse_args(["--allow-partial", "run"])
    after = _build_parser().parse_args(["run", "--allow-partial"])
    assert before.allow_partial is True
    assert after.allow_partial is True
    assert _build_parser().parse_args(["load"]).allow_partial is False
