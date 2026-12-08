"""Enterprise-level metrics and PNG charts built from the gold Parquet files.

An enterprise is counted once per 8-digit CNPJ root (``cnpj_basico``), so a company
with a matriz and several filiais contributes exactly once. Reading the gold data
directly keeps this command independent of PostgreSQL.
"""

from __future__ import annotations

import csv
import os
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .config import Settings
from .duck import connect
from .utils import sql_literal, write_json_atomic

_METRICS_SQL = """
WITH roots AS (
  SELECT
    substr(cnpj, 1, 8) AS cnpj_basico,
    bool_or(flag_socio_estrangeiro) AS socio_estrangeiro,
    bool_or(doc_alvo) AS doc_alvo,
    CAST(count(*) AS BIGINT) AS estabelecimentos
  FROM read_parquet({gold})
  GROUP BY 1
),
enriched AS (
  SELECT roots.*, emp.cod_porte
  FROM roots
  LEFT JOIN read_parquet({silver}) emp ON emp.cnpj = roots.cnpj_basico
)
SELECT
  count(*),
  count(*) FILTER (WHERE socio_estrangeiro),
  count(*) FILTER (WHERE doc_alvo),
  count(*) FILTER (WHERE cod_porte = '03'),
  coalesce(sum(estabelecimentos), 0)
FROM enriched
"""


class InsightsError(RuntimeError):
    """Raised when insights cannot be produced."""


def _percent(part: int, whole: int) -> float:
    return round(100.0 * part / whole, 2) if whole else 0.0


def compute_metrics(settings: Settings) -> dict[str, Any]:
    """Return company-level counts and percentages from the gold layer."""

    gold_files = sorted(settings.gold_dir.glob("partition=*/empresa_socios.parquet"))
    silver_files = sorted(settings.silver_dir.glob("empresas/partition=*/empresas.parquet"))
    if not gold_files:
        raise InsightsError(
            f"No gold data under {settings.gold_dir}; run the pipeline before 'insights'"
        )
    if not silver_files:
        raise InsightsError(
            f"No silver empresas data under {settings.silver_dir}; run the pipeline first"
        )

    gold_glob = settings.gold_dir / "partition=*" / "empresa_socios.parquet"
    silver_glob = settings.silver_dir / "empresas" / "partition=*" / "empresas.parquet"
    query = _METRICS_SQL.format(gold=sql_literal(gold_glob), silver=sql_literal(silver_glob))

    connection = connect(settings)
    try:
        enterprises, foreign, doc_alvo, epp, establishments = (
            int(value) for value in connection.execute(query).fetchone()
        )
    finally:
        connection.close()

    return {
        "generated_at": datetime.now(UTC).isoformat(),
        "unit": "enterprise = distinct 8-digit CNPJ root (cnpj_basico)",
        "gold_partitions": [int(path.parent.name.split("=")[1]) for path in gold_files],
        "enterprises": enterprises,
        "establishments": establishments,
        "with_foreign_partner": {
            "count": foreign,
            "percent": _percent(foreign, enterprises),
        },
        "without_foreign_partner": {
            "count": enterprises - foreign,
            "percent": _percent(enterprises - foreign, enterprises),
        },
        "doc_alvo_true": {
            "count": doc_alvo,
            "percent": _percent(doc_alvo, enterprises),
            "definition": "cod_porte == '03' and qtde_socios > 1",
        },
        "doc_alvo_false": {
            "count": enterprises - doc_alvo,
            "percent": _percent(enterprises - doc_alvo, enterprises),
        },
        "epp_enterprises": epp,
        "doc_alvo_percent_of_epp": _percent(doc_alvo, epp),
    }


def _write_csv(path: Path, metrics: dict[str, Any]) -> None:
    total = metrics["enterprises"]
    rows = [
        ("enterprises", total, 100.0 if total else 0.0),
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
        (
            "epp_enterprises",
            metrics["epp_enterprises"],
            _percent(metrics["epp_enterprises"], total),
        ),
    ]
    temporary = path.with_suffix(path.suffix + ".part")
    with temporary.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["metric", "enterprises", "percent_of_enterprises"])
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
    axis.set_ylabel("Enterprises (distinct CNPJ roots)")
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
    total = metrics["enterprises"]
    foreign = metrics["with_foreign_partner"]["count"]
    doc_alvo = metrics["doc_alvo_true"]["count"]
    partners_path = target / "international_partners.png"
    doc_path = target / "doc_alvo.png"
    _bar_chart(
        pyplot,
        partners_path,
        f"Enterprises with international partners (n={total:,})",
        ["With foreign partner", "Without foreign partner"],
        [foreign, total - foreign],
        total,
    )
    _bar_chart(
        pyplot,
        doc_path,
        f"Enterprises with doc_alvo = true (n={total:,})",
        ["doc_alvo = true", "doc_alvo = false"],
        [doc_alvo, total - doc_alvo],
        total,
    )

    return {
        "output_dir": str(target),
        "files": [str(path) for path in (json_path, csv_path, partners_path, doc_path)],
        "enterprises": total,
        "with_foreign_partner_percent": metrics["with_foreign_partner"]["percent"],
        "doc_alvo_percent": metrics["doc_alvo_true"]["percent"],
    }
