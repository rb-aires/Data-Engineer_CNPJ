"""Gold layer: one row per 14-digit establishment, ready for serving."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from .config import Settings
from .duck import connect, copy_csv, copy_parquet, count
from .logging import get_logger
from .silver import QualityError
from .utils import sql_literal, write_json_atomic

logger = get_logger(__name__)


_GOLD_SQL = """
CREATE OR REPLACE TEMP TABLE gold_partition AS
WITH socios_agg AS (
  SELECT
    cnpj,
    CAST(count(*) AS INTEGER) AS qtde_socios,
    bool_or(tipo_socio = 3) AS flag_socio_estrangeiro
  FROM read_parquet({socios})
  GROUP BY cnpj
)
SELECT
  est.cnpj,
  COALESCE(sa.qtde_socios, 0)::INTEGER AS qtde_socios,
  COALESCE(sa.flag_socio_estrangeiro, FALSE) AS flag_socio_estrangeiro,
  (emp.cod_porte = '03' AND COALESCE(sa.qtde_socios, 0) > 1) AS doc_alvo,
  CAST({partition} AS SMALLINT) AS source_partition
FROM read_parquet({estabelecimentos}) est
JOIN read_parquet({empresas}) emp ON emp.cnpj = est.cnpj_basico
LEFT JOIN socios_agg sa ON sa.cnpj = est.cnpj_basico
"""


_ORPHANS_SQL = """
SELECT est.cnpj, est.cnpj_basico
FROM read_parquet({estabelecimentos}) est
LEFT JOIN read_parquet({empresas}) emp ON emp.cnpj = est.cnpj_basico
WHERE emp.cnpj IS NULL
"""


def run_gold(settings: Settings, partition: int) -> dict[str, Any]:
    """Aggregate silver datasets into the establishment-grain gold dataset."""

    empresas_path = settings.silver_parquet_path("empresas", partition)
    socios_path = settings.silver_parquet_path("socios", partition)
    establishments_path = settings.silver_parquet_path("estabelecimentos", partition)
    for path in (empresas_path, socios_path, establishments_path):
        if not path.is_file():
            raise FileNotFoundError(f"Silver Parquet not found: {path}")

    connection = connect(settings)
    try:
        connection.execute(
            _GOLD_SQL.format(
                socios=sql_literal(socios_path),
                estabelecimentos=sql_literal(establishments_path),
                empresas=sql_literal(empresas_path),
                partition=int(partition),
            )
        )

        rows = count(connection, "SELECT count(*) FROM gold_partition")
        establishments = count(
            connection,
            f"SELECT count(*) FROM read_parquet({sql_literal(establishments_path)})",
        )

        connection.execute(
            "CREATE OR REPLACE TEMP TABLE gold_orphans AS "
            + _ORPHANS_SQL.format(
                estabelecimentos=sql_literal(establishments_path),
                empresas=sql_literal(empresas_path),
            )
        )
        orphans = count(connection, "SELECT count(*) FROM gold_orphans")

        orphan_ratio = orphans / establishments if establishments else 0.0
        if orphan_ratio > settings.reject_ratio_limit:
            raise QualityError(
                f"estabelecimentos partition {partition}: {orphans} of {establishments} "
                f"rows have no matching empresa ({orphan_ratio:.4%}), above the "
                f"{settings.reject_ratio_limit:.4%} limit"
            )
        if rows + orphans != establishments:
            raise QualityError(
                f"gold reconciliation failed for partition {partition}: "
                f"{rows} gold rows + {orphans} orphans != {establishments} establishments"
            )

        copy_parquet(
            connection,
            """
            SELECT cnpj, qtde_socios, flag_socio_estrangeiro, doc_alvo, source_partition
            FROM gold_partition
            """,
            settings.gold_parquet_path(partition),
        )
        copy_parquet(
            connection,
            "SELECT cnpj, cnpj_basico FROM gold_orphans",
            settings.gold_orphans_path(partition),
        )
        copy_csv(
            connection,
            """
            SELECT cnpj, qtde_socios, flag_socio_estrangeiro, doc_alvo, source_partition
            FROM gold_partition
            """,
            settings.gold_csv_path(partition),
        )

        summary = {
            "partition": partition,
            "generated_at": datetime.now(tz=UTC).isoformat(),
            "run_id": settings.run_id,
            "pipeline_version": settings.version,
            "rows": rows,
            "establishments": establishments,
            "orphans": orphans,
            "orphan_ratio": orphan_ratio,
            "doc_alvo_true": count(
                connection, "SELECT count(*) FROM gold_partition WHERE doc_alvo"
            ),
            "flag_socio_estrangeiro_true": count(
                connection,
                "SELECT count(*) FROM gold_partition WHERE flag_socio_estrangeiro",
            ),
            "socios_total": count(
                connection, "SELECT coalesce(sum(qtde_socios), 0) FROM gold_partition"
            ),
            "outputs": {
                "parquet": str(settings.gold_parquet_path(partition)),
                "csv": str(settings.gold_csv_path(partition)),
                "orphans": str(settings.gold_orphans_path(partition)),
            },
        }
        write_json_atomic(settings.gold_summary_path(partition), summary)
        logger.info(
            "gold dataset written",
            extra={
                "stage": "gold",
                "partition": partition,
                "rows": rows,
                "orphans": orphans,
                "doc_alvo_true": summary["doc_alvo_true"],
            },
        )
        return summary
    finally:
        connection.close()
