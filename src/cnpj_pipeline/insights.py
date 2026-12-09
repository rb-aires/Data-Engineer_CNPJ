"""Company-level metrics and PNG charts built from the gold Parquet file.

Each gold row is one company (8-digit CNPJ root), so the counts below are counts
of companies. The gold file is read directly, so PostgreSQL is not required.
"""

from __future__ import annotations

import csv
import json
import os
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .config import Settings
from .duck import connect
from .utils import sql_literal, write_json_atomic

_METRICS_SQL = """
SELECT
  count(*),
  count(*) FILTER (WHERE flag_socio_estrangeiro),
  count(*) FILTER (WHERE doc_alvo),
  count(*) FILTER (WHERE cod_porte = '03')
FROM read_parquet({gold})
"""


class InsightsError(RuntimeError):
    """Raised when insights cannot be produced."""


def _percent(part: int, whole: int) -> float:
    return round(100.0 * part / whole, 2) if whole else 0.0


def compute_metrics(settings: Settings) -> dict[str, Any]:
    """Return company counts and percentages from the gold layer."""

    gold_path = settings.gold_parquet_path
    if not gold_path.is_file():
        raise InsightsError(f"No gold data at {gold_path}; run the pipeline before 'insights'")

    connection = connect(settings)
    try:
        companies, foreign, doc_alvo, epp = (
            int(value)
            for value in connection.execute(
                _METRICS_SQL.format(gold=sql_literal(gold_path))
            ).fetchone()
        )
    finally:
        connection.close()

    run_info: dict[str, Any] = {}
    if settings.gold_summary_path.is_file():
        summary = json.loads(settings.gold_summary_path.read_text(encoding="utf-8"))
        run_info = {
            "partitions": summary["partitions"],
            "complete": summary["complete"],
            "orphan_socios": summary["orphan_socios"],
            "socios_rows": summary["socios_rows"],
            "orphan_ratio": summary["orphan_ratio"],
        }

    return {
        "generated_at": datetime.now(tz=UTC).isoformat(),
        "unit": "company = 8-digit CNPJ root (cnpj_basico)",
        **run_info,
        "companies": companies,
        "with_foreign_partner": {
            "count": foreign,
            "percent": _percent(foreign, companies),
        },
        "without_foreign_partner": {
            "count": companies - foreign,
            "percent": _percent(companies - foreign, companies),
        },
        "doc_alvo_true": {
            "count": doc_alvo,
            "percent": _percent(doc_alvo, companies),
            "definition": "cod_porte == '03' and qtde_socios > 1",
        },
        "doc_alvo_false": {
            "count": companies - doc_alvo,
            "percent": _percent(companies - doc_alvo, companies),
        },
        "epp_companies": epp,
        "doc_alvo_percent_of_epp": _percent(doc_alvo, epp),
    }


def _write_csv(path: Path, metrics: dict[str, Any]) -> None:
    total = metrics["companies"]
    rows = [
        ("companies", total, 100.0 if total else 0.0),
        (
            "with_foreign_partner",
            metrics["with_foreign_partner"]["count"],
            metrics["with_foreign_partner"]["percent"],
        ),
        (
            "without_foreign_partner",
            metrics["without_foreign_partner"]["count"],
            metrics["without_foreign_partner"]["percent"],
        ),
        ("doc_alvo_true", metrics["doc_alvo_true"]["count"], metrics["doc_alvo_true"]["percent"]),
        (
            "doc_alvo_false",
            metrics["doc_alvo_false"]["count"],
            metrics["doc_alvo_false"]["percent"],
        ),
        ("epp_companies", metrics["epp_companies"], _percent(metrics["epp_companies"], total)),
    ]
    temporary = path.with_suffix(path.suffix + ".part")
    with temporary.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["metric", "companies", "percent_of_companies"])
        writer.writerows(rows)
    os.replace(temporary, path)


def _load_pyplot() -> Any:
    try:
        import matplotlib
    except ImportError as exc:
        raise InsightsError(
            "Charts need matplotlib; install the optional extra with: pip install '.[plot]'"
        ) from exc
    matplotlib.use("Agg")
    import matplotlib.pyplot as pyplot

    return pyplot


def _bar_chart(
    pyplot: Any,
    path: Path,
    title: str,
    labels: list[str],
    counts: list[int],
    total: int,
) -> None:
    figure, axis = pyplot.subplots(figsize=(7, 5))
    bars = axis.bar(labels, counts, color=["#1f77b4", "#ff7f0e"])
    axis.bar_label(
        bars,
        labels=[f"{count:,}\n{_percent(count, total):.1f}%" for count in counts],
    )
    axis.set_title(title)
    axis.set_ylabel("Companies (8-digit CNPJ roots)")
    axis.set_ylim(0, max(max(counts) * 1.15, 1))
    figure.tight_layout()
    temporary = path.with_suffix(path.suffix + ".part")
    figure.savefig(temporary, format="png", dpi=150)
    pyplot.close(figure)
    os.replace(temporary, path)


def run_insights(settings: Settings, output_dir: str | Path | None = None) -> dict[str, Any]:
    """Write insights.json, insights.csv and two PNG charts; return the file list."""

    target = Path(output_dir) if output_dir else settings.reports_dir
    target.mkdir(parents=True, exist_ok=True)
    metrics = compute_metrics(settings)

    json_path = target / "insights.json"
    csv_path = target / "insights.csv"
    write_json_atomic(json_path, metrics)
    _write_csv(csv_path, metrics)

    pyplot = _load_pyplot()
    total = metrics["companies"]
    foreign = metrics["with_foreign_partner"]["count"]
    doc_alvo = metrics["doc_alvo_true"]["count"]
    partners_path = target / "international_partners.png"
    doc_path = target / "doc_alvo.png"
    title_note = "" if metrics.get("complete", True) else " - PARTIAL, not all partitions"
    _bar_chart(
        pyplot,
        partners_path,
        f"Companies with international partners (n={total:,}){title_note}",
        ["With foreign partner", "Without foreign partner"],
        [foreign, total - foreign],
        total,
    )
    _bar_chart(
        pyplot,
        doc_path,
        f"Companies with doc_alvo = true (n={total:,}){title_note}",
        ["doc_alvo = true", "doc_alvo = false"],
        [doc_alvo, total - doc_alvo],
        total,
    )

    return {
        "output_dir": str(target),
        "files": [str(path) for path in (json_path, csv_path, partners_path, doc_path)],
        "companies": total,
        "complete": metrics.get("complete"),
        "with_foreign_partner_percent": metrics["with_foreign_partner"]["percent"],
        "doc_alvo_percent": metrics["doc_alvo_true"]["percent"],
    }
