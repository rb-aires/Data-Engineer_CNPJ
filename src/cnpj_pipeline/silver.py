"""Silver layer: typed, validated and deduplicated Parquet datasets."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb

from .config import DATASETS, Settings
from .download import update_manifest_rows
from .duck import connect, copy_parquet, count
from .logging import get_logger
from .utils import sql_literal, write_json_atomic

logger = get_logger(__name__)


class QualityError(RuntimeError):
    """Raised when a data-quality threshold is violated."""


EMPRESAS_COLUMNS: tuple[str, ...] = (
    "cnpj_basico_raw",
    "razao_social",
    "natureza_raw",
    "qualificacao_raw",
    "capital_raw",
    "porte_raw",
    "ente_federativo_responsavel",
)

SOCIOS_COLUMNS: tuple[str, ...] = (
    "cnpj_basico_raw",
    "tipo_raw",
    "nome_socio",
    "documento_raw",
    "qualificacao_socio",
    "data_entrada",
    "pais",
    "representante_legal",
    "nome_representante",
    "qualificacao_representante",
    "faixa_etaria",
)

ESTABELECIMENTOS_COLUMNS: tuple[str, ...] = (
    "cnpj_basico_raw",
    "cnpj_ordem_raw",
    "cnpj_dv_raw",
    "identificador_matriz_filial",
    "nome_fantasia",
    "situacao_cadastral",
    "data_situacao_cadastral",
    "motivo_situacao_cadastral",
    "nome_cidade_exterior",
    "pais",
    "data_inicio_atividade",
    "cnae_fiscal_principal",
    "cnae_fiscal_secundaria",
    "tipo_logradouro",
    "logradouro",
    "numero",
    "complemento",
    "bairro",
    "cep",
    "uf",
    "municipio",
    "ddd_1",
    "telefone_1",
    "ddd_2",
    "telefone_2",
    "ddd_fax",
    "fax",
    "correio_eletronico",
    "situacao_especial",
    "data_situacao_especial",
)


def _read_csv(path: Path | str, columns: tuple[str, ...]) -> str:
    """Build a typed-position read_csv call for a headerless RFB file."""

    column_map = "{" + ", ".join(f"'{name}': 'VARCHAR'" for name in columns) + "}"
    return (
        f"read_csv({sql_literal(path)}, "
        "delim=';', header=false, quote='\"', escape='\"', "
        "encoding='latin-1', all_varchar=true, auto_detect=false, "
        f"null_padding=true, columns={column_map})"
    )


def _capital_social_sql(raw_column: str) -> str:
    raw = f"coalesce(trim({raw_column}), '')"
    return (
        "CASE "
        f"WHEN {raw} = '' THEN 0.0 "
        f"WHEN contains({raw}, ',') THEN "
        f"try_cast(replace(replace({raw}, '.', ''), ',', '.') AS DOUBLE) "
        f"ELSE try_cast({raw} AS DOUBLE) END"
    )


def _silver_empresas(
    connection: duckdb.DuckDBPyConnection, settings: Settings, partition: int
) -> dict[str, Any]:
    csv_path = settings.bronze_csv_path("empresas", partition)
    if not csv_path.is_file():
        raise FileNotFoundError(f"Bronze CSV not found: {csv_path}")

    connection.execute(
        f"CREATE OR REPLACE TEMP TABLE raw_empresas AS SELECT * FROM {_read_csv(csv_path, EMPRESAS_COLUMNS)}"
    )
    rows_in = count(connection, "SELECT count(*) FROM raw_empresas")

    connection.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE typed_empresas AS
        WITH base AS (
          SELECT
            coalesce(trim(cnpj_basico_raw), '') AS cnpj_raw,
            coalesce(trim(razao_social), '') AS razao_social,
            coalesce(trim(natureza_raw), '') AS natureza_raw,
            coalesce(trim(qualificacao_raw), '') AS qualificacao_raw,
            coalesce(trim(capital_raw), '') AS capital_raw,
            coalesce(trim(porte_raw), '') AS porte_raw
          FROM raw_empresas
        ),
        typed AS (
          SELECT
            *,
            upper(lpad(cnpj_raw, 8, '0')) AS cnpj,
            try_cast(natureza_raw AS INTEGER) AS natureza_juridica,
            try_cast(qualificacao_raw AS INTEGER) AS qualificacao_responsavel,
            {_capital_social_sql("capital_raw")} AS capital_social,
            lpad(porte_raw, 2, '0') AS cod_porte
          FROM base
        )
        SELECT
          *,
          coalesce(concat_ws(';',
            CASE WHEN cnpj_raw = '' OR NOT regexp_matches(upper(cnpj_raw), '^[A-Z0-9]{{1,8}}$')
                 THEN 'invalid_cnpj' END,
            CASE WHEN razao_social = '' THEN 'empty_razao_social' END,
            CASE WHEN natureza_juridica IS NULL OR natureza_juridica <= 0
                 THEN 'invalid_natureza_juridica' END,
            CASE WHEN qualificacao_responsavel IS NULL OR qualificacao_responsavel < 0
                 THEN 'invalid_qualificacao_responsavel' END,
            CASE WHEN capital_social IS NULL OR capital_social < 0
                 THEN 'invalid_capital_social' END,
            CASE WHEN cod_porte NOT IN ('00', '01', '03', '05')
                 THEN 'invalid_cod_porte' END
          ), '') AS _reasons
        FROM typed
        """
    )

    duplicates = count(
        connection,
        """
        SELECT count(*) FROM (
          SELECT cnpj FROM typed_empresas
          WHERE _reasons = ''
          GROUP BY cnpj HAVING count(*) > 1
        )
        """,
    )
    if duplicates:
        raise QualityError(f"empresas partition {partition}: {duplicates} duplicated CNPJ roots")

    rows_valid = count(connection, "SELECT count(*) FROM typed_empresas WHERE _reasons = ''")
    rows_rejected = count(connection, "SELECT count(*) FROM typed_empresas WHERE _reasons <> ''")

    copy_parquet(
        connection,
        """
        SELECT cnpj, razao_social, natureza_juridica,
               qualificacao_responsavel, capital_social, cod_porte
        FROM typed_empresas
        WHERE _reasons = ''
        """,
        settings.silver_parquet_path("empresas", partition),
    )
    copy_parquet(
        connection,
        "SELECT * FROM typed_empresas WHERE _reasons <> ''",
        settings.silver_rejected_path("empresas", partition),
    )

    return {
        "rows_in": rows_in,
        "rows_valid": rows_valid,
        "rows_rejected": rows_rejected,
        "duplicates": duplicates,
        "warnings": {},
    }


def _silver_socios(
    connection: duckdb.DuckDBPyConnection, settings: Settings, partition: int
) -> dict[str, Any]:
    csv_path = settings.bronze_csv_path("socios", partition)
    if not csv_path.is_file():
        raise FileNotFoundError(f"Bronze CSV not found: {csv_path}")

    connection.execute(
        f"CREATE OR REPLACE TEMP TABLE raw_socios AS SELECT * FROM {_read_csv(csv_path, SOCIOS_COLUMNS)}"
    )
    rows_in = count(connection, "SELECT count(*) FROM raw_socios")

    connection.execute(
        """
        CREATE OR REPLACE TEMP TABLE typed_socios AS
        WITH base AS (
          SELECT
            coalesce(trim(cnpj_basico_raw), '') AS cnpj_raw,
            coalesce(trim(tipo_raw), '') AS tipo_raw,
            coalesce(trim(nome_socio), '') AS nome_socio,
            coalesce(trim(documento_raw), '') AS documento_raw
          FROM raw_socios
        ),
        typed AS (
          SELECT
            *,
            upper(lpad(cnpj_raw, 8, '0')) AS cnpj,
            try_cast(tipo_raw AS INTEGER) AS tipo_socio,
            CASE
              WHEN try_cast(tipo_raw AS INTEGER) = 3 THEN '99999999999999'
              WHEN documento_raw = '' THEN '00000000000000'
              WHEN contains(documento_raw, '*') THEN lpad(documento_raw, 14, '0')
              ELSE lpad(
                upper(regexp_replace(documento_raw, '[^A-Za-z0-9]', '', 'g')),
                14,
                '0'
              )
            END AS documento_socio
          FROM base
        )
        SELECT
          *,
          documento_raw AS documento_socio_raw,
          coalesce(concat_ws(';',
            CASE WHEN cnpj_raw = '' OR NOT regexp_matches(upper(cnpj_raw), '^[A-Z0-9]{1,8}$')
                 THEN 'invalid_cnpj' END,
            CASE WHEN tipo_socio IS NULL OR tipo_socio NOT IN (1, 2, 3)
                 THEN 'invalid_tipo_socio' END,
            CASE WHEN nome_socio = '' THEN 'empty_nome_socio' END
          ), '') AS _reasons
        FROM typed
        """
    )

    rows_valid = count(connection, "SELECT count(*) FROM typed_socios WHERE _reasons = ''")
    rows_rejected = count(connection, "SELECT count(*) FROM typed_socios WHERE _reasons <> ''")

    connection.execute(
        """
        CREATE OR REPLACE TEMP TABLE dedup_socios AS
        SELECT
          cnpj,
          tipo_socio,
          nome_socio,
          documento_socio,
          min(documento_socio_raw) AS documento_socio_raw
        FROM typed_socios
        WHERE _reasons = ''
        GROUP BY cnpj, tipo_socio, nome_socio, documento_socio
        """
    )
    rows_dedup = count(connection, "SELECT count(*) FROM dedup_socios")
    duplicates_removed = rows_valid - rows_dedup

    empty_docs = count(
        connection,
        """
        SELECT count(*) FROM typed_socios
        WHERE _reasons = '' AND tipo_socio IN (1, 2) AND documento_socio_raw = ''
        """,
    )
    foreign_docs_present = count(
        connection,
        """
        SELECT count(*) FROM typed_socios
        WHERE _reasons = '' AND tipo_socio = 3 AND documento_socio_raw <> ''
        """,
    )
    masked_docs = count(
        connection,
        "SELECT count(*) FROM typed_socios WHERE _reasons = '' AND contains(documento_socio_raw, '*')",
    )

    copy_parquet(
        connection,
        """
        SELECT cnpj, tipo_socio, nome_socio, documento_socio, documento_socio_raw
        FROM dedup_socios
        """,
        settings.silver_parquet_path("socios", partition),
    )
    copy_parquet(
        connection,
        "SELECT * FROM typed_socios WHERE _reasons <> ''",
        settings.silver_rejected_path("socios", partition),
    )

    return {
        "rows_in": rows_in,
        "rows_valid": rows_valid,
        "rows_rejected": rows_rejected,
        "rows_after_dedup": rows_dedup,
        "duplicates_removed": duplicates_removed,
        "warnings": {
            "empty_documents_for_domestic_partners": empty_docs,
            "foreign_partner_with_document": foreign_docs_present,
            "masked_documents": masked_docs,
        },
    }


def _silver_estabelecimentos(
    connection: duckdb.DuckDBPyConnection, settings: Settings, partition: int
) -> dict[str, Any]:
    csv_path = settings.bronze_csv_path("estabelecimentos", partition)
    if not csv_path.is_file():
        raise FileNotFoundError(f"Bronze CSV not found: {csv_path}")

    connection.execute(
        f"CREATE OR REPLACE TEMP TABLE raw_estabelecimentos AS SELECT * FROM {_read_csv(csv_path, ESTABELECIMENTOS_COLUMNS)}"
    )
    rows_in = count(connection, "SELECT count(*) FROM raw_estabelecimentos")

    connection.execute(
        """
        CREATE OR REPLACE TEMP TABLE typed_estabelecimentos AS
        WITH base AS (
          SELECT
            coalesce(trim(cnpj_basico_raw), '') AS cnpj_basico_raw,
            coalesce(trim(cnpj_ordem_raw), '') AS cnpj_ordem_raw,
            coalesce(trim(cnpj_dv_raw), '') AS cnpj_dv_raw
          FROM raw_estabelecimentos
        ),
        typed AS (
          SELECT
            *,
            upper(lpad(cnpj_basico_raw, 8, '0')) AS cnpj_basico,
            upper(lpad(cnpj_ordem_raw, 4, '0')) AS cnpj_ordem,
            lpad(cnpj_dv_raw, 2, '0') AS cnpj_dv
          FROM base
        ),
        composed AS (
          SELECT
            *,
            cnpj_basico || cnpj_ordem || cnpj_dv AS cnpj
          FROM typed
        )
        SELECT
          *,
          coalesce(concat_ws(';',
            CASE WHEN cnpj_basico_raw = ''
                      OR NOT regexp_matches(upper(cnpj_basico_raw), '^[A-Z0-9]{1,8}$')
                 THEN 'invalid_cnpj_basico' END,
            CASE WHEN cnpj_ordem_raw = ''
                      OR NOT regexp_matches(upper(cnpj_ordem_raw), '^[A-Z0-9]{1,4}$')
                 THEN 'invalid_cnpj_ordem' END,
            CASE WHEN cnpj_dv_raw = '' OR NOT regexp_matches(cnpj_dv_raw, '^[0-9]{1,2}$')
                 THEN 'invalid_cnpj_dv' END,
            CASE WHEN NOT regexp_matches(
                      upper(cnpj_basico) || upper(cnpj_ordem) || cnpj_dv,
                      '^[A-Z0-9]{12}[0-9]{2}$'
                 ) THEN 'invalid_full_cnpj' END
          ), '') AS _reasons
        FROM composed
        """
    )

    duplicates = count(
        connection,
        """
        SELECT count(*) FROM (
          SELECT cnpj FROM typed_estabelecimentos
          WHERE _reasons = ''
          GROUP BY cnpj HAVING count(*) > 1
        )
        """,
    )
    if duplicates:
        raise QualityError(
            f"estabelecimentos partition {partition}: {duplicates} duplicated full CNPJs"
        )

    rows_valid = count(
        connection, "SELECT count(*) FROM typed_estabelecimentos WHERE _reasons = ''"
    )
    rows_rejected = count(
        connection, "SELECT count(*) FROM typed_estabelecimentos WHERE _reasons <> ''"
    )

    copy_parquet(
        connection,
        """
        SELECT cnpj, cnpj_basico
        FROM typed_estabelecimentos
        WHERE _reasons = ''
        """,
        settings.silver_parquet_path("estabelecimentos", partition),
    )
    copy_parquet(
        connection,
        "SELECT * FROM typed_estabelecimentos WHERE _reasons <> ''",
        settings.silver_rejected_path("estabelecimentos", partition),
    )

    return {
        "rows_in": rows_in,
        "rows_valid": rows_valid,
        "rows_rejected": rows_rejected,
        "duplicates": duplicates,
        "warnings": {},
    }


def _referential_checks(
    connection: duckdb.DuckDBPyConnection, settings: Settings, partition: int
) -> dict[str, int]:
    empresas_path = settings.silver_parquet_path("empresas", partition)
    socios_path = settings.silver_parquet_path("socios", partition)
    establishments_path = settings.silver_parquet_path("estabelecimentos", partition)

    socios_orphans = count(
        connection,
        f"""
        SELECT count(*) FROM read_parquet({sql_literal(socios_path)}) s
        LEFT JOIN read_parquet({sql_literal(empresas_path)}) e ON e.cnpj = s.cnpj
        WHERE e.cnpj IS NULL
        """,
    )
    establishment_orphans = count(
        connection,
        f"""
        SELECT count(*) FROM read_parquet({sql_literal(establishments_path)}) est
        LEFT JOIN read_parquet({sql_literal(empresas_path)}) e ON e.cnpj = est.cnpj_basico
        WHERE e.cnpj IS NULL
        """,
    )
    return {
        "socios_without_empresa": socios_orphans,
        "estabelecimentos_without_empresa": establishment_orphans,
    }


def run_silver(settings: Settings, partition: int) -> dict[str, Any]:
    """Run all silver transformations for one partition."""

    connection = connect(settings)
    try:
        report: dict[str, Any] = {
            "partition": partition,
            "generated_at": datetime.now(tz=UTC).isoformat(),
            "run_id": settings.run_id,
            "pipeline_version": settings.version,
            "datasets": {},
            "thresholds": {
                "reject_ratio_limit": settings.reject_ratio_limit,
                "orphan_ratio_limit": settings.reject_ratio_limit,
            },
        }

        for dataset in DATASETS:
            logger.info(
                "starting silver transformation",
                extra={"stage": "silver", "dataset": dataset, "partition": partition},
            )
            if dataset == "empresas":
                result = _silver_empresas(connection, settings, partition)
            elif dataset == "socios":
                result = _silver_socios(connection, settings, partition)
            elif dataset == "estabelecimentos":
                result = _silver_estabelecimentos(connection, settings, partition)
            else:
                raise ValueError(f"Unknown dataset: {dataset}")

            reject_ratio = result["rows_rejected"] / result["rows_in"] if result["rows_in"] else 0.0
            result["reject_ratio"] = reject_ratio
            report["datasets"][dataset] = result
            update_manifest_rows(settings, dataset, partition, result["rows_in"])
            logger.info(
                "silver transformation finished",
                extra={
                    "stage": "silver",
                    "dataset": dataset,
                    "partition": partition,
                    "rows_in": result["rows_in"],
                    "rows_valid": result["rows_valid"],
                    "rows_rejected": result["rows_rejected"],
                },
            )

            if reject_ratio > settings.reject_ratio_limit:
                raise QualityError(
                    f"{dataset} partition {partition}: reject ratio {reject_ratio:.4f} "
                    f"exceeds limit {settings.reject_ratio_limit:.4f}"
                )

        report["referential"] = _referential_checks(connection, settings, partition)
        write_json_atomic(settings.quality_report_path(partition), report)
        return report
    finally:
        connection.close()
