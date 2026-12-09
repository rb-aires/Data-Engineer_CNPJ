# Architecture

This document explains the design and the reasons behind it. Field-level rules
are in [data-contracts.md](data-contracts.md); commands and recovery steps are in
[operations.md](operations.md).

## 1. Goal

Produce a serving table with one row per company, containing:

- the number of partners,
- whether any partner is foreign,
- whether the company matches the `doc_alvo` rule,

and serve it from PostgreSQL so the result can be queried and plotted.

## 2. Grain: the company root

The gold grain is the **8-digit company root** (`cnpj_basico`). Each `Empresas`
row is one company, and each `Socios` row is one partner of one company.

The earlier design used the 14-digit establishment and therefore required
`Estabelecimentos`. The questions this project answers are company-level, so the
establishment file was removed. This also removes the orphan problem that came
with it: an establishment's root was often absent from the same partition's
`Empresas` file.

## 3. Partitions are not aligned by company

The official files are split into ten partitions (`0`–`9`). The split is not by
company root. Measured on the 2023-05 snapshot:

- about 21% of the company roots appearing in `Socios` partition 0 are also in
  `Empresas` partition 0;
- the root ranges of the two partitions overlap across the whole key space.

Consequences:

- A join inside one partition gives wrong partner counts and flags.
- Gold must read **all partitions** of `Empresas` and `Socios` together.
- A partial run (for example `PARTITIONS=0`) is correct for testing but produces
  partial counts. Gold records `complete: true|false`, and the charts say so.
- A root repeated across `Empresas` partitions would be double counted. Gold
  checks for this and fails above `REJECT_RATIO_LIMIT`.

A serving table loaded from all ten partitions is protected: a later partial load
is refused unless the operator passes `--allow-partial`.

## 4. Layers

```mermaid
flowchart LR
    Source["Official RFB files<br/>Empresas0-9.zip<br/>Socios0-9.zip"] --> Bronze
    Bronze["Bronze<br/>raw ZIP, extracted CSV,<br/>SHA-256 manifest"] --> Silver
    Silver["Silver (per partition)<br/>UTF-8 transcoding,<br/>typed, validated, deduplicated Parquet"] --> Gold
    Gold["Gold (all partitions)<br/>one row per company root<br/>Parquet + CSV + summary"] --> Serving
    Serving["PostgreSQL 18<br/>gold.empresa_socios<br/>gold.vw_empresa_socios"]
```

### 4.1 Bronze

Purpose: keep the original bytes and make every later step reproducible.

- Downloads are resumable (HTTP `Range`). A `.part` file is promoted only after
  the transfer completes.
- The ZIP is hashed (SHA-256), the first member is extracted, and its CSV is hashed.
- A manifest records source URL, sizes, member name and hashes. An existing
  manifest is reused unless `FORCE_DOWNLOAD=true`.

Layout:

```text
bronze/<dataset>/partition=<n>/source/<ZIP>
bronze/<dataset>/partition=<n>/extracted/<dataset>.csv
bronze/<dataset>/partition=<n>/manifest.json
```

### 4.2 Silver

Purpose: make the data typed, validated and deduplicated, per partition.

1. **Transcode** the raw Latin-1 CSV to a temporary UTF-8 copy. NUL bytes are
   removed and C1 control bytes are kept; both counts go to the quality report.
   DuckDB's own Latin-1 reader rejects the C1 range, which is why this step exists.
   The temporary copy is deleted after the raw table is created.
2. **Read** the CSV with explicit positional column names (`all_varchar=true`),
   so no column is guessed from the data.
3. **Type and normalize**: CNPJ roots are padded to 8 characters, documents are
   normalized, capital is parsed from the Brazilian decimal format.
4. **Validate**: invalid rows are written to a quarantine Parquet with reasons.
5. **Deduplicate**: exact duplicate partner rows are removed. A company root
   repeated inside one `Empresas` partition is an error.
6. **Gate**: the dataset fails when its reject ratio exceeds `REJECT_RATIO_LIMIT`.

Outputs per partition:

```text
silver/<dataset>/partition=<n>/<dataset>.parquet
silver/_rejected/<dataset>/partition=<n>/<dataset>_rejected.parquet
silver/_quality/partition=<n>/report.json
```

### 4.3 Gold

Purpose: one analytical row per company, across all requested partitions.

```sql
WITH socios_agg AS (
  SELECT cnpj,
         count(*)                  AS qtde_socios,
         bool_or(tipo_socio = 3)   AS flag_socio_estrangeiro
  FROM socios_all
  GROUP BY cnpj
)
SELECT emp.cnpj AS cnpj_basico,
       emp.cod_porte,
       coalesce(sa.qtde_socios, 0)                                AS qtde_socios,
       coalesce(sa.flag_socio_estrangeiro, false)                 AS flag_socio_estrangeiro,
       (emp.cod_porte = '03' AND coalesce(sa.qtde_socios, 0) > 1) AS doc_alvo
FROM empresas_all emp
LEFT JOIN socios_agg sa ON sa.cnpj = emp.cnpj;
```

- Companies without partners are kept, with `qtde_socios = 0`.
- Partner rows whose root is not in any `Empresas` partition are counted as
  orphans. They are reported, not treated as errors; the ratio is logged when it
  exceeds `REJECT_RATIO_LIMIT`.
- Outputs: `gold/empresa_socios.parquet`, `gold/empresa_socios.csv`,
  `gold/summary.json` (partitions, `complete`, counts, orphan ratio).

### 4.4 Serving (PostgreSQL)

Purpose: a stable, queryable table with an audit trail.

- `gold.empresa_socios` holds the data, keyed by `cnpj_basico`.
- `gold.vw_empresa_socios` exposes the four public columns.
- `ops.load_runs` records each load: run id, status, partitions, rows, errors.

A load reads the CSV into a temporary staging table, then, in one transaction
guarded by an advisory lock, truncates the table and inserts the staged rows. A
failure rolls everything back, so readers never see a partial table.

## 5. Orchestration

`run` executes, in order:

1. For each requested partition: bronze ingestion and silver transformation.
2. One gold build across all requested partitions.
3. One transactional load.

Stages can also run alone (`bronze`, `silver`, `gold`, `load`), which is how
operators recover from a failed stage without redownloading.

## 6. Analysis layer

`insights` reads the gold Parquet directly with DuckDB and writes JSON and CSV
metrics plus two PNG charts. It does not need PostgreSQL. Its counts are company
counts, the same grain as the table.

## 7. Container and runtime

- One image (`python:3.15.2-slim-bookworm`), non-root user `pipeline` (uid 10001).
- Compose services: `db` (PostgreSQL 18, persistent volume) and `pipeline`
  (the batch job, exits when finished).
- The pipeline waits for `db` to report healthy before loading.
- Data lives in named volumes (`pipeline_data`, `postgres_data`). Removing them
  deletes the downloads and the database.

## 8. Design decisions

| Decision | Reason |
|---|---|
| Company root grain | The questions are company-level; establishments add data volume but no answer |
| All partitions in gold | Partitions are not aligned by root; per-partition joins are wrong |
| Full table replacement | Simple, atomic, and the table is small enough to rebuild each run |
| DuckDB for file work | Fast columnar SQL over CSV and Parquet with bounded memory |
| PostgreSQL for serving | Transactions, indexes and clients everyone already has |
| Explicit column lists | Official files have no header; positions must be fixed in code |
| Quarantine, not deletion | Rejected rows stay inspectable, with the reason |
| Completeness flag | A partial dataset must never be mistaken for the market total |
