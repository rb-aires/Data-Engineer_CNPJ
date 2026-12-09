"""Command-line interface for the CNPJ medallion pipeline."""

from __future__ import annotations

import argparse
import json
import re
import sys
from collections.abc import Sequence
from dataclasses import asdict, replace
from typing import Any

from .config import VALID_SOURCE_MODES, ConfigError, Settings
from .download import SourceError
from .gold import run_gold
from .insights import InsightsError, run_insights
from .load import DatabaseError, run_load, verify
from .logging import setup_logging
from .pipeline import run_bronze, run_pipeline
from .sample import generate_sample
from .silver import QualityError, run_silver


def _add_common_options(parser: argparse.ArgumentParser, *, subcommand: bool) -> None:
    """Add the global options to a parser.

    The same options are accepted before and after the subcommand, so both
    ``--all run`` and ``run --all`` work. Subcommand copies use SUPPRESS so they
    never overwrite a value given before the subcommand.
    """

    def default(value: Any) -> Any:
        return argparse.SUPPRESS if subcommand else value

    parser.add_argument(
        "--env-file", default=default(".env"), help="dotenv file to load (default: .env)"
    )
    parser.add_argument(
        "--partitions",
        default=default(None),
        help="Override PARTITIONS: e.g. 0, 0,1,2 or all",
    )
    parser.add_argument(
        "--all",
        action="store_true",
        default=default(False),
        help="Process all ten partitions (equivalent to --partitions all)",
    )
    parser.add_argument(
        "--source-mode",
        choices=sorted(VALID_SOURCE_MODES),
        default=default(None),
        help="Override SOURCE_MODE",
    )
    parser.add_argument(
        "--log-format",
        choices=("json", "text"),
        default=default(None),
        help="Override LOG_FORMAT",
    )
    parser.add_argument("--run-id", default=default(None), help="Override the generated run id")
    parser.add_argument(
        "--allow-partial",
        action="store_true",
        default=default(False),
        help="Allow a partial dataset to replace a complete serving table",
    )


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="cnpj-pipeline",
        description="Brazilian CNPJ open data: bronze/silver/gold pipeline.",
    )
    _add_common_options(parser, subcommand=False)

    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("run", help="Run bronze, silver, gold and the database load")
    commands.add_parser("bronze", help="Download and extract raw files only")
    commands.add_parser("silver", help="Build typed/validated Parquet datasets")
    commands.add_parser("gold", help="Build the company-level gold dataset")
    commands.add_parser("load", help="Load gold into PostgreSQL")
    commands.add_parser("sample", help="Write a synthetic local dataset for a smoke test")
    commands.add_parser("verify", help="Print serving-database statistics")
    commands.add_parser("config", help="Print the resolved configuration (secrets redacted)")
    insights = commands.add_parser(
        "insights", help="Write company metrics and PNG charts from the gold data"
    )
    insights.add_argument(
        "--output",
        default=None,
        help="Directory for the reports (default: DATA_DIR/reports)",
    )
    for subparser in commands.choices.values():
        _add_common_options(subparser, subcommand=True)
    return parser


def _redact_dsn(dsn: str) -> str:
    return re.sub(r"://([^:/@]+):[^@]*@", r"://\1:***@", dsn)


def _settings_from_args(args: argparse.Namespace) -> Settings:
    settings = Settings.from_env(
        env_file=args.env_file,
        source_mode=args.source_mode,
        partitions="all" if args.all else args.partitions,
        run_id=args.run_id,
    )
    if args.log_format:
        settings = replace(settings, log_format=args.log_format)
    return settings


def _print(payload: object) -> None:
    print(json.dumps(payload, indent=2, ensure_ascii=False, default=str))


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)

    try:
        settings = _settings_from_args(args)
        settings.ensure_directories()
        setup_logging(
            log_format=settings.log_format,
            log_dir=settings.run_logs_dir,
            run_id=settings.run_id,
        )

        if args.command == "config":
            data = asdict(settings)
            data.pop("mirror_password", None)
            data["pg_dsn"] = _redact_dsn(settings.pg_dsn)
            _print(data)
            return 0

        if args.command == "sample":
            _print(generate_sample(settings))
            return 0

        if args.command == "verify":
            _print(verify(settings))
            return 0

        if args.command == "bronze":
            _print({"manifests": run_bronze(settings)})
            return 0

        if args.command == "silver":
            _print(
                {
                    "partitions": [
                        run_silver(settings, partition) for partition in settings.partitions
                    ]
                }
            )
            return 0

        if args.command == "gold":
            _print(run_gold(settings))
            return 0

        if args.command == "load":
            _print(run_load(settings, allow_partial=args.allow_partial))
            return 0

        if args.command == "insights":
            _print(run_insights(settings, output_dir=args.output))
            return 0

        if args.command == "run":
            _print(run_pipeline(settings, allow_partial=args.allow_partial))
            return 0

        parser.error(f"Unknown command: {args.command}")
        return 2
    except (
        ConfigError,
        SourceError,
        QualityError,
        DatabaseError,
        InsightsError,
        FileNotFoundError,
    ) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
