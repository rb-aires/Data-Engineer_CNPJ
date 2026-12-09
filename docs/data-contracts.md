# Data contracts

This document defines what each layer guarantees. Each rule is enforced in code
and checked by the tests.

## 1. Source files

Official files, one ZIP per partition and dataset. Every ZIP contains one data
member: semicolon-delimited, Latin-1, quoted fields, no header.

| Dataset | File | Member suffix | Columns used |
|---|---|---|---|
| Empresas | `Empresas{n}.zip` | `.EMPRECSV` | 6 of 7 (see §2) |
| Socios | `Socios{n}.zip` | `.SOCIOCSV` | 4 of 11 (see §3) |

`n` ranges from `0` to `9`. The member name carries a snapshot prefix that
changes over time (for example `K3241.K03200Y0.D30513`), so it is read from the
archive and never hardcoded.

`Estabelecimentos` is not used.

### 1.1 Raw text repair (silver)

Before parsing, silver streams each raw file into a temporary UTF-8 copy. Two
byte patterns found in the official files are handled explicitly:

- **NUL bytes** (`0x00`) are not valid in CSV text and are removed.
- **C1 control bytes** (`0x80`–`0x9F`) are kept as control characters. DuckDB's
  Latin-1 reader rejects them, so the decoding is done in Python.

The counts are stored per dataset in the quality report under
`raw_transcoding`. A non-zero count is a data-quality signal, not a failure.
The temporary copy needs roughly the size of the raw CSV free in
`DUCKDB_TEMP_DIR` (for example about 1 GB for one `Empresas` partition).

## 2. Empresas (silver)

One row per company. Positional columns from the source:

| Position | Source name | Silver column | Type | Rule |
|---|---|---|---|---|
| 0 | `cnpj_basico_raw` | `cnpj` | `VARCHAR` | Trimmed, upper-cased, left-padded to 8 |
| 1 | `razao_social` | `razao_social` | `VARCHAR` | Trimmed; must not be empty |
| 2 | `natureza_raw` | `natureza_juridica` | `INTEGER` | Positive |
| 3 | `qualificacao_raw` | `qualificacao_responsavel` | `INTEGER` | Zero or positive |
| 4 | `capital_raw` | `capital_social` | `DOUBLE` | Brazilian format (`1.234,56`) or plain; empty means `0`; must not be negative |
| 5 | `porte_raw` | `cod_porte` | `VARCHAR(2)` | Left-padded to 2; one of `00`, `01`, `03`, `05` |

Rejection reasons: `invalid_cnpj`, `empty_razao_social`,
`invalid_natureza_juridica`, `invalid_qualificacao_responsavel`,
`invalid_capital_social`, `invalid_cod_porte`.

Invariants:

- `cnpj` is a string, never an integer. Leading zeros are meaningful.
- `cnpj` is unique within a partition. A repeat stops the run.
- `cod_porte = '03'` identifies EPP companies, which the `doc_alvo` rule uses.

## 3. Socios (silver)

One row per partner of a company. Positional columns used:

| Position | Source name | Silver column | Type | Rule |
|---|---|---|---|---|
| 0 | `cnpj_basico_raw` | `cnpj` | `VARCHAR` | 8-character company root |
| 1 | `tipo_raw` | `tipo_socio` | `INTEGER` | `1` legal entity, `2` individual, `3` foreign; others rejected |
| 2 | `nome_socio` | `nome_socio` | `VARCHAR` | Trimmed; must not be empty |
| 3 | `documento_raw` | `documento_socio` | `VARCHAR(14)` | See document rules below |

### 3.1 Document rules

`documento_socio` always has exactly 14 characters:

- `tipo_socio = 3` (foreign partner): the sentinel `99999999999999`. The source
  leaves the document empty for these partners.
- empty document for a domestic partner: `00000000000000`.
- masked CPF (contains `*`): kept as received and left-padded with zeros to 14
  characters. The masked digits are not recoverable.
- otherwise: letters and digits only, left-padded with zeros to 14 characters.

### 3.2 Deduplication

Two partner rows that are identical in every column are a source duplicate and
are removed before aggregation. The silver report records `duplicates_removed`.

## 4. Gold

One row per **company**, identified by its 8-digit root.

| Column | Type | Meaning |
|---|---|---|
| `cnpj_basico` | `VARCHAR(8)` | Company root (primary key in the table) |
| `cod_porte` | `VARCHAR(2)` | Company size code (kept in the table, not in the view) |
| `qtde_socios` | `INTEGER` | Number of partner rows of the company (`0` when none) |
| `flag_socio_estrangeiro` | `BOOLEAN` | At least one partner with `tipo_socio = 3` |
| `doc_alvo` | `BOOLEAN` | `cod_porte = '03'` **and** `qtde_socios > 1` |

Rules:

- The gold universe is every valid company from every requested `Empresas`
  partition. Companies with no partners are included with `qtde_socios = 0`.
- Partner aggregates are computed over the partners of **all** requested `Socios`
  partitions, joined on the company root.
- A partner row whose root is absent from every `Empresas` partition is an
  orphan. It is counted in `gold/summary.json` and excluded from `qtde_socios`.

### 4.1 Completeness

`gold/summary.json` contains `partitions` and `complete`. `complete` is `true`
only when all ten partitions (`0`–`9`) were included. Partial results are valid
for tests and demos but are not market totals. The `insights` charts are titled
`PARTIAL` when `complete` is `false`.

### 4.2 Gates

Gold fails when:

- the share of company roots repeated across partitions exceeds `REJECT_RATIO_LIMIT`;
Orphan partner rows are **reported, not failed**. `gold/summary.json` records
`orphan_socios`, `orphan_ratio` and `orphan_ratio_above_limit`, and the run log
warns when the ratio exceeds `REJECT_RATIO_LIMIT`.

## 5. Serving (PostgreSQL)

### 5.1 Table

```sql
CREATE TABLE gold.empresa_socios (
    cnpj_basico             VARCHAR(8) PRIMARY KEY,
    cod_porte               VARCHAR(2) NOT NULL,
    qtde_socios             INTEGER NOT NULL CHECK (qtde_socios >= 0),
    flag_socio_estrangeiro  BOOLEAN NOT NULL,
    doc_alvo                BOOLEAN NOT NULL,
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT empresa_socios_cnpj_basico_format CHECK (cnpj_basico ~ '^[A-Z0-9]{8}$')
);
```

### 5.2 Public view

```sql
CREATE VIEW gold.vw_empresa_socios AS
SELECT cnpj_basico, qtde_socios, flag_socio_estrangeiro, doc_alvo
FROM gold.empresa_socios;
```

The view has exactly these four columns and is the public contract.

### 5.3 Load semantics

Each load replaces the table in one transaction. `ops.load_runs` records the
rows deleted and inserted, and the `complete` flag and partitions of the load.

**Partial protection:** a load whose gold build is partial (`complete = false`)
does not replace a table last loaded with `complete = true`. It is refused before
any work. A refused `load` is recorded as `failed`; a `run` refused at its start writes no audit row. `--allow-partial` overrides
the check. A missing or unknown previous state does not block the load.

### 5.4 Audit table

`ops.load_runs`: `run_id`, `pipeline_version`, `status` (`running`, `success`,
`failed`), `partitions`, `rows_loaded`, timestamps and the error text on failure.

## 6. Quality report

Written to `silver/_quality/partition=<n>/report.json` for each partition:

```json
{
  "partition": 0,
  "run_id": "...",
  "datasets": {
    "empresas": {
      "rows_in": 13217534, "rows_valid": 13217533, "rows_rejected": 1,
      "duplicates": 0, "reject_ratio": 0.0000756,
      "raw_transcoding": {"nul_bytes_removed": 0, "c1_control_bytes": 0}
    },
    "socios": {
      "rows_in": 4603315, "rows_valid": 4602899, "rows_rejected": 416,
      "duplicates_removed": 5,
      "raw_transcoding": {"nul_bytes_removed": 4, "c1_control_bytes": 1}
    }
  },
  "thresholds": {"reject_ratio_limit": 0.01}
}
```

The figures above are illustrative; the actual values come from each run.

## 7. Invariants checked by the tests

1. Every silver CNPJ root is 8 characters and alphanumeric.
2. Every silver partner document is 14 characters, and foreign partners have the sentinel.
3. Gold has one row per company root, with no duplicates.
4. `doc_alvo` equals `cod_porte = '03' AND qtde_socios > 1` for every row.
5. A partner row in one partition counts for a company in another partition.
6. The public view has exactly four columns.
7. Reloading the same gold data leaves the same row count.
