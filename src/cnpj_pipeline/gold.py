"""Gold layer: one row per 8-digit company root, built across all partitions.

Empresas and Socios are split into partitions by the source, not by company root,
so a partner row in partition 0 can belong to a company in any other partition.
Gold therefore joins the silver files of every requested partition at once.
"""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .config import Settings
from .duck import connect, copy_csv, copy_parquet, count
from .logging import get_logger
from .silver import QualityError
from .utils import sql_literal, write_json_atomic

logger = get_logger(__name__)

ALL_PARTITIONS = tuple(range(10))


def _silver_files(settings: Settings, dataset: str) -> list[Path]:
    paths = [settings.silver_parquet_path(dataset, partition) for partition in settings.partitions]
    for path in paths:
        if not path.is_file():
            raise FileNotFoundError(f"Silver Parquet not found: {path}")
    return paths


def _file_list(paths: list[Path]) -> str:
    return "[" + ", ".join(sql_literal(path) for path in paths) + "]"


_GOLD_SQL = """
CREATE OR REPLACE TEMP VIEW empresas_all AS
SELECT * FROM read_parquet({empresas});

CREATE OR REPLACE TEMP VIEW socios_all AS
SELECT * FROM read_parquet({socios});

CREATE OR REPLACE TEMP TABLE gold_company AS
WITH socios_agg AS (
  SELECT
    cnpj,
    CAST(count(*) AS INTEGER) AS qtde_socios,
    bool_or(tipo_socio = 3) AS flag_socio_estrangeiro
  FROM socios_all
  GROUP BY cnpj
)
SELECT
  emp.cnpj AS cnpj_basico,
  emp.cod_porte,
  COALESCE(sa.qtde_socios, 0)::INTEGER AS qtde_socios,
  COALESCE(sa.flag_socio_estrangeiro, FALSE) AS flag_socio_estrangeiro,
  (emp.cod_porte = '03' AND COALESCE(sa.qtde_socios, 0) > 1) AS doc_alvo
FROM empresas_all emp
LEFT JOIN socios_agg sa ON sa.cnpj = emp.cnpj
"""

_OUTPUT_COLUMNS = "cnpj_basico, cod_porte, qtde_socios, flag_socio_estrangeiro, doc_alvo"


def run_gold(settings: Settings) -> dict[str, Any]:
    """Build the company-root gold dataset from every requested partition."""

    empresas_files = _silver_files(settings, "empresas")
    socios_files = _silver_files(settings, "socios")
    complete = tuple(sorted(settings.partitions)) == ALL_PARTITIONS

    connection = connect(settings)
    try:
        connection.execute(
            _GOLD_SQL.format(
                empresas=_file_list(empresas_files),
                socios=_file_list(socios_files),
            )
        )

        companies = count(connection, "SELECT count(*) FROM gold_company")
        company_rows = count(connection, "SELECT count(*) FROM empresas_all")
        duplicated_companies = company_rows - count(
            connection, "SELECT count(DISTINCT cnpj) FROM empresas_all"
        )
        socios_rows = count(connection, "SELECT count(*) FROM socios_all")
        orphan_socios = count(
            connection,
            """
            SELECT count(*) FROM socios_all s
            WHERE NOT EXISTS (SELECT 1 FROM empresas_all e WHERE e.cnpj = s.cnpj)
            """,
        )
        orphan_ratio = orphan_socios / socios_rows if socios_rows else 0.0
        duplicate_ratio = duplicated_companies / company_rows if company_rows else 0.0

        if duplicate_ratio > settings.reject_ratio_limit:
            raise QualityError(
                f"empresas: {duplicated_companies} company roots appear in more than one "
                f"partition ({duplicate_ratio:.4%}), above the "
                f"{settings.reject_ratio_limit:.4%} limit"
            )
        copy_parquet(
            connection,
            f"SELECT {_OUTPUT_COLUMNS} FROM gold_company",
            settings.gold_parquet_path,
        )
        copy_csv(
            connection,
            f"SELECT {_OUTPUT_COLUMNS} FROM gold_company",
            settings.gold_csv_path,
        )

        summary = {
            "generated_at": datetime.now(tz=UTC).isoformat(),
            "run_id": settings.run_id,
            "pipeline_version": settings.version,
            "partitions": list(settings.partitions),
            "complete": complete,
            "companies": companies,
            "duplicated_companies": duplicated_companies,
            "socios_rows": socios_rows,
            "orphan_socios": orphan_socios,
            "orphan_ratio": orphan_ratio,
            "orphan_ratio_above_limit": orphan_ratio > settings.reject_ratio_limit,
            "doc_alvo_true": count(connection, "SELECT count(*) FROM gold_company WHERE doc_alvo"),
            "flag_socio_estrangeiro_true": count(
                connection, "SELECT count(*) FROM gold_company WHERE flag_socio_estrangeiro"
            ),
            "epp_companies": count(
                connection, "SELECT count(*) FROM gold_company WHERE cod_porte = '03'"
            ),
            "outputs": {
                "parquet": str(settings.gold_parquet_path),
                "csv": str(settings.gold_csv_path),
            },
        }
        write_json_atomic(settings.gold_summary_path, summary)
        if not complete:
            logger.warning(
                "gold built from a subset of partitions; results are partial",
                extra={"stage": "gold", "partitions": list(settings.partitions)},
            )
        if orphan_ratio > settings.reject_ratio_limit:
            logger.warning(
                "partner rows without a matching empresa exceed the reporting threshold",
                extra={
                    "stage": "gold",
                    "orphan_socios": orphan_socios,
                    "socios_rows": socios_rows,
                    "orphan_ratio": round(orphan_ratio, 6),
                    "complete": complete,
                },
            )
        logger.info(
            "gold dataset written",
            extra={
                "stage": "gold",
                "companies": companies,
                "orphan_socios": orphan_socios,
                "doc_alvo_true": summary["doc_alvo_true"],
                "complete": complete,
            },
        )
        return summary
    finally:
        connection.close()
