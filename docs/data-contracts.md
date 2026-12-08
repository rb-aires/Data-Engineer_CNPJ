# Data contracts

This document is the authoritative description of every value that crosses a
layer boundary. If code and this document disagree, the code is wrong.

## 1. Source files

The Receita Federal publishes ten partitions per dataset. Each partition is a
ZIP with exactly one data member:

| Dataset | File | Member suffix | Delimiter | Encoding | Header |
|---|---|---|---|---|---|
| Empresas | `Empresas{n}.zip` | `.EMPRECSV` | `;` | Latin-1 (ISO-8859-1) | none |
| Socios | `Socios{n}.zip` | `.SOCIOCSV` | `;` | Latin-1 | none |
| Estabelecimentos | `Estabelecimentos{n}.zip` | `.ESTABELE` | `;` | Latin-1 | none |

All fields are quoted with `"`. The member name carries a snapshot prefix that
changes over time (for example `K3241.K03200Y0.D30513`), so it is never
hardcoded.

## 2. Empresas

Source columns, in order:

| # | Column | Used | Source type | Notes |
|---|---|---|---|---|
| 0 | `cnpj_basico` | yes | text, 8 | zero-padded numeric root |
| 1 | `razao_social` | yes | text | legal name |
| 2 | `natureza_juridica` | yes | integer code | 4 digits |
| 3 | `qualificacao_responsavel` | yes | integer code | 2 digits |
| 4 | `capital_social` | yes | decimal comma | e.g. `1.234.567,89` |
| 5 | `cod_porte` | yes | text, 2 | `00`, `01`, `03`, `05` |
| 6 | `ente_federativo_responsavel` | no | text | only for public bodies |

### Silver contract

| Column | DuckDB type | Rule |
|---|---|---|
| `cnpj` | `VARCHAR` | trimmed, upper-cased, left-padded to 8 |
| `razao_social` | `VARCHAR` | trimmed, must be non-empty |
| `natureza_juridica` | `INTEGER` | `try_cast`, must be `> 0` |
| `qualificacao_responsavel` | `INTEGER` | `try_cast`, must be `>= 0` |
| `capital_social` | `DOUBLE` | Brazilian decimal parsing, must be `>= 0` |
| `cod_porte` | `VARCHAR` | left-padded to 2, must be one of `00`,`01`,`03`,`05` |

Rules:

- **`cnpj` is a string, never an integer.** Leading zeros are meaningful.
- An empty `cnpj_basico`, a root containing characters outside
  `^[A-Z0-9]{1,8}$`, or a duplicate root rejects the row.
- Capital parsing removes thousands separators (`.`) and maps `,` to `.`.
  Empty capital becomes `0.0`. A negative or non-numeric value rejects the row.
- `cod_porte` is a string so that `00` and `01` keep their leading zero. The
  official code table is `00` (not informed), `01` (micro), `03` (EPP),
  `05` (other). Values outside the table reject the row.

## 3. Socios

Source columns, in order:

| # | Column | Used | Source type | Notes |
|---|---|---|---|---|
| 0 | `cnpj_basico` | yes | text, 8 | company root |
| 1 | `tipo_socio` | yes | integer | `1` PJ, `2` PF, `3` foreign |
| 2 | `nome_socio` | yes | text | partner name |
| 3 | `documento_socio` | yes | text | CPF/CNPJ, possibly masked |
| 4 | `qualificacao_socio` | no | integer | relationship code |
| 5 | `data_entrada` | no | text | `YYYYMMDD` |
| 6 | `pais` | no | text | country code for foreign partners |
| 7 | `representante_legal` | no | text | legal representative document |
| 8 | `nome_representante` | no | text | legal representative name |
| 9 | `qualificacao_representante` | no | integer | representative code |
| 10 | `faixa_etaria` | no | integer | age band |

### Silver contract

| Column | DuckDB type | Rule |
|---|---|---|
| `cnpj` | `VARCHAR` | trimmed, upper-cased, left-padded to 8 |
| `tipo_socio` | `INTEGER` | must be `1`, `2` or `3` |
| `nome_socio` | `VARCHAR` | trimmed, must be non-empty |
| `documento_socio` | `VARCHAR(14)` | normalized as below |
| `documento_socio_raw` | `VARCHAR` | exact source value, kept for audit |

### Document normalization

The reference value for a foreign partner is exactly **fourteen nines**:
`99999999999999`.

| Source case | `documento_socio` |
|---|---|
| `tipo_socio = 3` (foreign), any source value | `99999999999999` |
| Numeric CPF, 11 digits | left-padded with zeros to 14 |
| Numeric CNPJ, 14 digits | unchanged |
| Masked CPF such as `***038019**` | left-padded with zeros to 14 → `000***038019**` |
| Empty document, domestic partner | `00000000000000`, recorded as a DQ warning |
| Alphanumeric CNPJ | upper-cased, non-alphanumerics removed, left-padded to 14 |

The 2023 snapshot stores foreign partners with an empty document instead of the
historical `NOVES` value. Deriving the sentinel from `tipo_socio = 3` is
therefore required, not optional.

Masked documents are deliberately **not** unmasked or invented. They are kept
verbatim (minus padding) and flagged in the quality report.

### Deduplication

Exact duplicate partner rows are removed using the full tuple:

```text
(cnpj, tipo_socio, nome_socio, documento_socio)
```

This prevents a duplicated source row from inflating `qtde_socios`. Removed
duplicates are counted in the silver report.

## 4. Estabelecimentos

Source columns, in order:

| # | Column | Used | Notes |
|---|---|---|---|
| 0 | `cnpj_basico` | yes | 8-digit root |
| 1 | `cnpj_ordem` | yes | 4-digit branch order |
| 2 | `cnpj_dv` | yes | 2 check digits |
| 3 | `identificador_matriz_filial` | no | `1` matriz, `2` filial |
| 4 | `nome_fantasia` | no | trade name |
| 5 | `situacao_cadastral` | no | registration status |
| 6 | `data_situacao_cadastral` | no | |
| 7 | `motivo_situacao_cadastral` | no | |
| 8 | `nome_cidade_exterior` | no | |
| 9 | `pais` | no | |
| 10 | `data_inicio_atividade` | no | |
| 11 | `cnae_fiscal_principal` | no | |
| 12 | `cnae_fiscal_secundaria` | no | |
| 13 | `tipo_logradouro` | no | |
| 14 | `logradouro` | no | |
| 15 | `numero` | no | |
| 16 | `complemento` | no | |
| 17 | `bairro` | no | |
| 18 | `cep` | no | |
| 19 | `uf` | no | |
| 20 | `municipio` | no | |
| 21 | `ddd_1` | no | |
| 22 | `telefone_1` | no | |
| 23 | `ddd_2` | no | |
| 24 | `telefone_2` | no | |
| 25 | `ddd_fax` | no | |
| 26 | `fax` | no | |
| 27 | `correio_eletronico` | no | |
| 28 | `situacao_especial` | no | |
| 29 | `data_situacao_especial` | no | |

All thirty columns are declared to the CSV reader so the positional layout is
explicit. Only the first three are persisted, because only they are needed to
construct the gold grain.

### Silver contract

| Column | DuckDB type | Rule |
|---|---|---|
| `cnpj_basico` | `VARCHAR` | trimmed, upper-cased, left-padded to 8 |
| `cnpj` | `VARCHAR(14)` | `cnpj_basico || lpad(ordem, 4) || lpad(dv, 2)` |

Full CNPJ format:

```text
^[A-Z0-9]{12}[0-9]{2}$
```

The alphanumeric prefix is intentional: the Receita Federal is introducing
alphanumeric CNPJ roots. CNPJs are therefore never cast to integers.

A duplicate 14-digit CNPJ inside a partition is a hard error. Different
establishments of the same root are expected and preserved (matriz + filiais).

## 5. Gold contract

One row per **14-digit establishment**.

| Column | Type | Nullable | Meaning |
|---|---|---|---|
| `cnpj` | `VARCHAR(14)` | no | full establishment CNPJ |
| `qtde_socios` | `INTEGER` | no | partners of the company root (`>= 0`) |
| `flag_socio_estrangeiro` | `BOOLEAN` | no | root has any partner with `tipo_socio = 3` |
| `doc_alvo` | `BOOLEAN` | no | `cod_porte = '03' AND qtde_socios > 1` |
| `source_partition` | `SMALLINT` | no | partition the row came from (technical) |

The public view exposes exactly the first four columns:

```sql
SELECT cnpj, qtde_socios, flag_socio_estrangeiro, doc_alvo
FROM gold.vw_empresa_socios;
```

### Semantics

`Empresas` and `Socios` are keyed by the **8-digit company root**. `doc_alvo`
and the partner aggregates are root attributes, so every establishment of the
same root (matriz and all filiais) receives identical values.

```text
qtde_socios            = count(partners of root), 0 when there are none
flag_socio_estrangeiro = exists(partner.tipo_socio = 3) for the root
doc_alvo               = (empresa.cod_porte = '03') AND (qtde_socios > 1)
```

A company with no partner rows is still emitted with `qtde_socios = 0` and
`flag_socio_estrangeiro = false`.

### Orphans

An establishment whose root is absent from the same `Empresas` partition cannot
be joined. It is **not** invented and **not** silently dropped:

- it is written to `gold/partition=<n>/empresa_socios_orphans.parquet`;
- it is excluded from `empresa_socios`;
- the run fails when the orphan ratio exceeds `REJECT_RATIO_LIMIT`.

Reconciliation enforced at runtime:

```text
gold_rows + orphan_establishments == valid_silver_establishments
```

## 6. PostgreSQL contract

Physical table:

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
```

Public view:

```sql
CREATE VIEW gold.vw_empresa_socios AS
SELECT cnpj, qtde_socios, flag_socio_estrangeiro, doc_alvo
FROM gold.empresa_socios;
```

`gold.empresa_socios` carries the technical `cnpj_basico`, `source_partition`
and `updated_at` columns. They are stable and safe to use operationally, but the
four-column view is the analytical contract.

### Desired query

```sql
SELECT cnpj, qtde_socios
FROM gold.vw_empresa_socios
WHERE doc_alvo
ORDER BY qtde_socios DESC;
```

This is supported by a partial index on `doc_alvo WHERE doc_alvo` plus the
primary-key index.

## 7. Quality report

`silver/_quality/partition=<n>/report.json`:

```json
{
  "partition": 0,
  "generated_at": "2026-01-01T00:00:00+00:00",
  "run_id": "...",
  "pipeline_version": "0.1.0",
  "thresholds": {
    "reject_ratio_limit": 0.01,
    "orphan_ratio_limit": 0.01
  },
  "datasets": {
    "empresas": {
      "rows_in": 100,
      "rows_valid": 99,
      "rows_rejected": 1,
      "duplicates": 0,
      "warnings": {},
      "reject_ratio": 0.01
    }
  },
  "referential": {
    "socios_without_empresa": 0,
    "estabelecimentos_without_empresa": 1
  }
}
```

Warnings include counts for masked partner documents and empty partner
documents. They are informational and do not fail the run.

## 8. Invariants

1. Bronze output is immutable: original ZIP bytes, extracted bytes and both
   SHA-256 digests are preserved.
2. Every CNPJ is a string with the documented width.
3. `cnpj_basico` in the serving table always equals `left(cnpj, 8)`.
4. `gold_rows + orphans = valid_establishments`.
5. `doc_alvo` implies `qtde_socios > 1`.
6. All establishments of a root share `qtde_socios`, `flag_socio_estrangeiro`
   and `doc_alvo`.
7. Reloading a partition leaves exactly one row per CNPJ.
