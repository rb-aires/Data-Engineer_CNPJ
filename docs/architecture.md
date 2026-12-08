# Architecture

## 1. Goals and constraints

The pipeline must:

1. Read the official Receita Federal CNPJ open data.
2. Preserve the raw source for auditability.
3. Produce a clean, typed, analytical dataset per the medallion architecture.
4. Serve a stable gold contract from a transactional database.
5. Run end-to-end with one Docker Compose command.
6. Stay small: no Spark cluster, no workflow engine, no application framework.

The gold grain is the **14-digit establishment**. This is the key architectural
decision, and it forces the third source file (`Estabelecimentos`) into the
pipeline because `Empresas` and `Socios` are keyed by the 8-digit company root.

## 2. Layering

```text
source (HTTP / local ZIP)
        │
        ▼
bronze/                          immutable raw
  <dataset>/partition=<n>/
    source/<Dataset><n>.zip
    extracted/<dataset>.csv
    manifest.json
        │
        ▼
silver/                          typed and validated
  <dataset>/partition=<n>/<dataset>.parquet
  _rejected/<dataset>/partition=<n>/<dataset>_rejected.parquet
  _quality/partition=<n>/report.json
        │
        ▼
gold/                            analytical contract
  partition=<n>/
    empresa_socios.parquet
    empresa_socios.csv          staging for PostgreSQL COPY
    empresa_socios_orphans.parquet
    summary.json
        │
        ▼
PostgreSQL
  gold.empresa_socios           physical table
  gold.vw_empresa_socios        4-column public contract
  ops.load_runs
  ops.partition_loads
```

Each layer only reads the previous layer. Bronze never transforms values.
Silver never joins across datasets except for reporting. Gold is the only layer
that performs the cross-dataset join.

## 3. Partition model

The official data is split into ten files per dataset, numbered `0` to `9`.
Partitions are **not** a time dimension: they are a stable hash/range split of
the 8-digit company root performed by the Receita Federal. Therefore:

- a full CNPJ belongs to exactly one partition;
- the same partition number must be used for `Empresas`, `Socios` and
  `Estabelecimentos`;
- reloading a partition is an independent, idempotent operation;
- `PARTITIONS=all` means partitions `0..9` processed sequentially.

The default `PARTITIONS=0` keeps the first run small and predictable.

## 4. Bronze layer

### 4.1 Responsibilities

- Resolve a source URL per dataset/partition.
- Download with retries, resume and redirect support.
- Extract the single data member from the ZIP without assuming its name.
- Preserve the original compressed bytes.
- Record a manifest with checksums and HTTP metadata.

### 4.2 Source resolution

| `SOURCE_MODE` | Behaviour |
|---|---|
| `remote` | `CNPJ_BASE_URL/<Dataset><n>.zip` |
| `mirror` | Each URL in `CNPJ_MIRROR_URLS` in order, then fail |
| `local` | Copy `<Dataset><n>.zip` from `SOURCE_DIR` |

Mirror downloads use HTTP Basic authentication only when `CNPJ_MIRROR_USER` is
set. An empty password is supported (public Nextcloud shares).

### 4.3 Download safety

- The download is written to a `.part` file and atomically renamed.
- An interrupted transfer is resumed with `Range: bytes=<size>-`.
- If the server ignores `Range` and returns `200`, the file is restarted from
  zero instead of being appended incorrectly.
- Three attempts with exponential backoff are made per URL.
- `httpx` enforces connect/read/write timeouts.

### 4.4 Extraction

ZIP members in the official data are named like:

```text
K3241.K03200Y0.D30513.EMPRECSV
K3241.K03200Y0.D30513.SOCIOCSV
K3241.K03200Y0.D30513.ESTABELE
```

The extractor does **not** hardcode these names. It takes the first non-directory
member, streams it to disk while hashing it, and records the member name in the
manifest. If an archive contains multiple members, a warning is logged and the
first one is used.

### 4.5 Manifest

`manifest.json` contains:

```json
{
  "dataset": "estabelecimentos",
  "partition": 0,
  "filename": "Estabelecimentos0.zip",
  "source_mode": "mirror",
  "source_url": "https://.../Estabelecimentos0.zip",
  "http_status": 200,
  "etag": "\"...\"",
  "last_modified": "Tue, 20 May 2025 19:20:41 GMT",
  "content_length": "1029996648",
  "zip_bytes": 1029996648,
  "zip_sha256": "...",
  "member_name": "K3241.K03200Y0.D30513.ESTABELE",
  "member_bytes": 3241000000,
  "csv_sha256": "...",
  "csv_bytes": 3241000000,
  "rows": 12345678,
  "row_counted_at": "...",
  "ingested_at": "...",
  "run_id": "...",
  "pipeline_version": "0.1.0"
}
```

On a rerun, bronze is skipped when the ZIP, the extracted CSV and the manifest
all exist and `FORCE_DOWNLOAD=false`.

## 5. Silver layer

DuckDB reads each CSV with explicit positional column names:

```sql
read_csv(
  '<path>',
  delim=';', header=false, quote='"', escape='"',
  encoding='latin-1', all_varchar=true,
  auto_detect=false, null_padding=true,
  columns={...}
)
```

Explicit columns avoid DuckDB's generated `column00`/`column0` names, which
change with the number of columns, and make the layout self-documenting.

### 5.1 Empresas

| Output | Type | Rule |
|---|---|---|
| `cnpj` | VARCHAR(8) | Trim, uppercase, left-pad with zeros |
| `razao_social` | VARCHAR | Trimmed, must not be empty |
| `natureza_juridica` | INTEGER | `try_cast`; must be `> 0` |
| `qualificacao_responsavel` | INTEGER | `try_cast`; must be `>= 0` |
| `capital_social` | DOUBLE | Brazilian decimal comma / thousand dots |
| `cod_porte` | VARCHAR(2) | Left-pad; must be `00`, `01`, `03` or `05` |

Capital parsing examples:

| Raw | Parsed |
|---|---|
| `5000,00` | `5000.0` |
| `1.234.567,89` | `1234567.89` |
| `0,00` | `0.0` |
| `""` | `0.0` |

`cod_porte` stays a string because `00` and `01` must keep their leading zeros.
An empty porte becomes `00` (“não informado”), matching the official code table.

Duplicate 8-digit roots inside a partition are a hard error.

### 5.2 Socios

| Output | Type | Rule |
|---|---|---|
| `cnpj` | VARCHAR(8) | Trim, uppercase, left-pad |
| `tipo_socio` | INTEGER | `1` (PJ), `2` (PF), `3` (foreign) |
| `nome_socio` | VARCHAR | Must not be empty |
| `documento_socio` | VARCHAR(14) | Normalized, see below |
| `documento_socio_raw` | VARCHAR | Exact source value, for audit |

Document normalization:

| Source case | `documento_socio` |
|---|---|
| Numeric CPF (11 digits) | Left-pad with zeros to 14 |
| Numeric CNPJ (14 digits) | Unchanged |
| Masked CPF such as `***038019**` | Left-pad with zeros to 14: `000***038019**` |
| Foreign partner (`tipo_socio = 3`), any source value | `99999999999999` |
| Empty document, domestic partner | `00000000000000` + DQ warning |

The 2023 snapshot publishes foreign partners with an empty document rather than
the historical `NOVES` value, so the sentinel is derived from `tipo_socio = 3`.

Exact duplicate partner rows are removed using
`(cnpj, tipo_socio, nome_socio, documento_socio)`. This prevents a duplicated
source row from inflating `qtde_socios`. The number of removed rows is reported.

### 5.3 Estabelecimentos

Only the first three columns are needed to build the gold grain:

| Output | Type | Rule |
|---|---|---|
| `cnpj_basico` | VARCHAR(8) | Trim, uppercase, left-pad |
| `cnpj` | VARCHAR(14) | `cnpj_basico || lpad(order, 4) || lpad(dv, 2)` |

Additional source columns are still declared in the reader so the positional
layout is explicit, but they are not persisted in silver.

Full CNPJ format:

```text
^[A-Z0-9]{12}[0-9]{2}$
```

The alphanumeric prefix is intentional: the Receita Federal is introducing
alphanumeric CNPJ roots. CNPJs are therefore **never** cast to integers.

Duplicate 14-digit CNPJs inside a partition are a hard error.

### 5.4 Quality gates

For each dataset:

```text
reject_ratio = rows_rejected / rows_in
```

The run fails when `reject_ratio > REJECT_RATIO_LIMIT` (default `0.01`). Rejected
rows are never discarded silently: they are written to Parquet with a `_reasons`
column, e.g.:

```text
invalid_cnpj;empty_razao_social;invalid_cod_porte
```

Referential checks recorded in the quality report:

- `socios_without_empresa`
- `estabelecimentos_without_empresa`

## 6. Gold layer

### 6.1 Aggregation

```sql
WITH socios_agg AS (
  SELECT
    cnpj,
    CAST(count(*) AS INTEGER) AS qtde_socios,
    bool_or(tipo_socio = 3) AS flag_socio_estrangeiro
  FROM silver_socios
  GROUP BY cnpj
)
SELECT
  est.cnpj,
  COALESCE(sa.qtde_socios, 0)::INTEGER           AS qtde_socios,
  COALESCE(sa.flag_socio_estrangeiro, FALSE)     AS flag_socio_estrangeiro,
  (emp.cod_porte = '03' AND COALESCE(sa.qtde_socios, 0) > 1) AS doc_alvo,
  <partition>                                    AS source_partition
FROM silver_estabelecimentos est
JOIN silver_empresas emp ON emp.cnpj = est.cnpj_basico
LEFT JOIN socios_agg sa  ON sa.cnpj = est.cnpj_basico;
```

### 6.2 Semantics

- `qtde_socios` is a **company-root** metric. Every branch of the same root gets
  the same value.
- `flag_socio_estrangeiro` is true when any partner of the root has
  `tipo_socio = 3`.
- `doc_alvo` is true when the root is an EPP (`cod_porte = '03'`) and has more
  than one partner.
- A company with no partners gets `qtde_socios = 0` and
  `flag_socio_estrangeiro = false`.
- An establishment whose root is absent from `Empresas` is **not** invented or
  silently dropped: it goes to `empresa_socios_orphans.parquet`, and the run
  fails if the orphan ratio exceeds `REJECT_RATIO_LIMIT`.

### 6.3 Reconciliation

```text
gold_rows + orphan_establishments == valid_silver_establishments
```

This invariant is enforced at runtime.

### 6.4 Outputs

- `empresa_socios.parquet` — typed gold dataset.
- `empresa_socios.csv` — staging artifact for PostgreSQL `COPY`.
- `empresa_socios_orphans.parquet` — rejected establishments with no company.
- `summary.json` — row counts, `doc_alvo` counts, foreign-partner counts,
  orphan ratio, run metadata and output paths.

## 7. Serving layer

### 7.1 Schema

```sql
CREATE TABLE gold.empresa_socios (
    cnpj                    VARCHAR(14) PRIMARY KEY,
    cnpj_basico             VARCHAR(8) GENERATED ALWAYS AS (left(cnpj, 8)) STORED,
    qtde_socios             INTEGER NOT NULL CHECK (qtde_socios >= 0),
    flag_socio_estrangeiro  BOOLEAN NOT NULL,
    doc_alvo                BOOLEAN NOT NULL,
    source_partition        SMALLINT NOT NULL,
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (cnpj ~ '^[A-Z0-9]{12}[0-9]{2}$')
);

CREATE VIEW gold.vw_empresa_socios AS
SELECT cnpj, qtde_socios, flag_socio_estrangeiro, doc_alvo
FROM gold.empresa_socios;
```

Indexes:

- primary key on `cnpj`;
- b-tree on `cnpj_basico` for root-level lookups;
- partial index on `doc_alvo WHERE doc_alvo` for the required target query.

### 7.2 Idempotent load algorithm

For each partition, inside one transaction:

1. Acquire `pg_advisory_xact_lock` to serialize loaders.
2. `DELETE FROM gold.empresa_socios WHERE source_partition = <n>`.
3. Create a `TEMP TABLE ... ON COMMIT DROP`.
4. `COPY` the gold CSV into the staging table.
5. Upsert staging rows into `gold.empresa_socios`.
6. Insert a row into `ops.partition_loads`.
7. Commit.

The advisory lock and the transaction are both released together. A failure at
any step rolls back the delete, the copy and the upsert, leaving the previous
partition content intact.

The upsert also makes the load safe if a CNPJ unexpectedly appears in a second
partition: the last load wins and `source_partition` is updated.

### 7.3 Audit

`ops.load_runs`:

| Column | Meaning |
|---|---|
| `run_id` | Pipeline run identifier |
| `pipeline_version` | Code version |
| `status` | `running`, `success`, `failed` |
| `partitions` | Requested partition list |
| `rows_loaded` | Total rows loaded by the run |
| `started_at`, `finished_at` | Timing |
| `error` | Failure message, if any |

`ops.partition_loads` records per-partition delete/insert counts.

The run record is committed before the load starts, so a crash leaves a
`running` or `failed` row instead of losing the audit trail.

## 8. Failure semantics

| Failure | Result |
|---|---|
| Source unavailable, all mirrors fail | Bronze aborts; no silver/gold changes |
| Invalid ZIP | Bronze aborts with `SourceError` |
| Quality threshold exceeded | Silver aborts; gold and DB untouched |
| Duplicate root or full CNPJ | Silver aborts |
| Orphan ratio exceeded | Gold aborts; DB untouched |
| PostgreSQL unavailable during load | Loader waits 90 s, then run marked `failed` |
| Load transaction error | Partition rollback; previous data preserved |
| Later partition fails | Earlier partitions remain committed; rerun is idempotent |

## 9. Resource strategy

DuckDB is configured with:

- an explicit `memory_limit` (`DUCKDB_MEMORY_LIMIT`, default `2GB`);
- a `temp_directory` on the data volume for spilling;
- a bounded thread count (`DUCKDB_THREADS`, default `4`);
- `preserve_insertion_order = false` to reduce memory pressure.

CSV is read in streaming fashion. Parquet is written with ZSTD compression.
The gold CSV is a separate staging artifact rather than a second analytical
copy.

PostgreSQL loading uses `COPY`, not row-by-row `INSERT`, and is batched per
partition.

## 10. Technology choices

| Choice | Why |
|---|---|
| Python 3.15 | Current language version; standard library covers CLI, logging and HTTP support via httpx |
| DuckDB | Columnar engine with excellent CSV/Parquet support, zero infrastructure, spills to disk |
| PostgreSQL 18 | Strong transactional guarantees, `COPY`, generated columns, partial indexes, mature operations |
| psycopg 3 | Modern PostgreSQL driver with fast binary wheels and COPY support |
| httpx | Timeouts, redirects, Basic auth and streaming |
| Docker Compose | Single-command reproducible runtime without a platform |
| argparse / stdlib | No framework needed for six commands |
| pytest / ruff | Fast tests and linting; no plugin sprawl |

No orchestration framework (Airflow, Dagster, Prefect) is included on purpose.
The pipeline is a single bounded job; adding a scheduler would increase
operational surface without improving correctness. A scheduler can call
`cnpj-pipeline run` externally when needed.
