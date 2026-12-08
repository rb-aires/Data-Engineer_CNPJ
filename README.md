# CNPJ Data Pipeline

[![CI](https://github.com/rb-aires/Data-Engineer_CNPJ/actions/workflows/ci.yml/badge.svg)](https://github.com/rb-aires/Data-Engineer_CNPJ/actions/workflows/ci.yml)

A Dockerized Python data engineering project that extracts the Brazilian public
CNPJ data from the Receita Federal open-data portal, processes it through a
strict **bronze → silver → gold** medallion architecture, and serves the gold
result from PostgreSQL.

The project is deliberately lean: DuckDB does the heavy lifting for file-based
transformations, PostgreSQL is the transactional serving layer, and Docker
Compose is the only orchestration required.

---

## What it produces

One **gold row per 14-digit establishment** (matriz and filiais), exposed by the
`gold.vw_empresa_socios` view:

| Column | Type | Meaning |
|---|---|---|
| `cnpj` | string (14) | Full establishment CNPJ: 8-digit root + 4-digit order + 2-digit check digits |
| `qtde_socios` | integer | Number of partners of the company root, repeated on every branch |
| `flag_socio_estrangeiro` | boolean | Root has at least one partner with `tipo_socio = 3` |
| `doc_alvo` | boolean | Root has `cod_porte = '03'` (EPP) **and** `qtde_socios > 1` |

`doc_alvo` and partner aggregates are company-root attributes, so **all
establishments of the same company inherit the same values**. See
[Data contracts](docs/data-contracts.md) for the full mapping.

---

## Architecture

```mermaid
flowchart LR
    RFB["Receita Federal<br/>Empresas, Socios,<br/>Estabelecimentos"] --> B

    subgraph B["Bronze — immutable raw"]
        B1["ZIP files + extracted CSV<br/>SHA-256 + manifest<br/>Latin-1, semicolon, no header"]
    end

    B --> S

    subgraph S["Silver — typed and validated"]
        S1["Empresas: typed, capital parsed<br/>Socios: normalized documents<br/>Estabelecimentos: 14-digit CNPJ"]
        S2["Parquet + rejected-row quarantine<br/>quality report JSON"]
    end

    S --> G

    subgraph G["Gold — analytical contract"]
        G1["One row per establishment<br/>socios aggregated by root<br/>doc_alvo rule"]
        G2["Parquet + CSV staging<br/>summary JSON + orphans"]
    end

    G --> P["PostgreSQL 18<br/>gold.empresa_socios<br/>gold.vw_empresa_socios<br/>ops audit tables"]
```

### Why three source files?

`Empresas` and `Socios` are keyed by the **8-digit company root**. The full
**14-digit establishment CNPJ** only exists in `Estabelecimentos`. Because the
gold grain is the establishment, the pipeline ingests all three files for the
same partition:

```text
Empresas{n}.zip
Socios{n}.zip
Estabelecimentos{n}.zip
```

### Medallion responsibilities

| Layer | Storage | Responsibility |
|---|---|---|
| Bronze | Raw ZIP + extracted CSV + JSON manifest | Download safely, verify, extract, checksum, keep original bytes |
| Silver | Parquet + JSON report + quarantine Parquet | Type columns, normalize CNPJs/documents/capital, validate, deduplicate |
| Gold | Parquet + CSV + JSON summary | Join establishments to root attributes, aggregate partners, apply `doc_alvo` |
| Serving | PostgreSQL | Transactional, indexed, idempotent serving with a stable 4-column view |

The full rationale and invariants are in
[docs/architecture.md](docs/architecture.md).

---

## Quick start

### Requirements

- Docker Engine with the Compose plugin (or a compatible Compose v2 setup)
- About **15 GB of free disk** for one partition, more for all ten
- Network access to the Receita Federal endpoint or a mirror

### Run with Docker

```bash
git clone https://github.com/rb-aires/Data-Engineer_CNPJ.git
cd Data-Engineer_CNPJ
docker compose up --build
```

That is the single required command. Defaults are used when `.env` is absent:

- source: official `https://dadosabertos.rfb.gov.br/CNPJ`
- partition: `0`
- PostgreSQL: `localhost:5432`, database/user/password `cnpj`

To customize, create `.env` first:

```bash
cp .env.example .env
# edit .env
docker compose up --build
```

The pipeline container exits when the run finishes. PostgreSQL keeps running so
you can query it; press `Ctrl-C` to stop the stack, or run detached:

```bash
docker compose up --build -d
docker compose logs -f pipeline
```

### Query the result

```bash
docker compose exec db psql -U cnpj -d cnpj
```

```sql
-- The public contract: exactly four columns
SELECT *
FROM gold.vw_empresa_socios
WHERE doc_alvo
ORDER BY qtde_socios DESC
LIMIT 20;

-- How many rows were loaded per partition?
SELECT source_partition, count(*)
FROM gold.empresa_socios
GROUP BY source_partition
ORDER BY source_partition;
```

Or from the host:

```bash
psql postgresql://cnpj:cnpj@localhost:5432/cnpj
```

### Smoke test without downloading

`make sample` generates a deterministic synthetic dataset (200 companies with
matrices, branches, foreign partners, masked CPFs, rejected rows and an orphan
establishment), runs the full pipeline and prints the serving statistics:

```bash
make sample
```

This is the fastest way to confirm Docker, DuckDB and PostgreSQL are working.

### Validate against real public data (2023-05 snapshot)

The official endpoint is not always reachable from every network. A historical
snapshot is available from the Receita Federal public share:

```bash
make test-real
```

This uses [`.env.test.example`](.env.test.example), a WebDAV mirror from May
2023, and processes partition `0` (~1.4 GB compressed, ~4.7 GB extracted). It is
ideal for an end-to-end validation but is **not current production data**.

### Metrics and charts

After the gold layer exists for at least one partition, generate the metrics and
two PNG charts:

```bash
make plot
```

The command reads the gold Parquet files directly, so PostgreSQL does not need to
be running. Results are copied to `./reports/`:

| File | Content |
|---|---|
| `insights.json` | All metrics, with the definitions and the partitions used |
| `insights.csv` | Counts and percentages in table form |
| `international_partners.png` | Enterprises with and without a foreign partner |
| `doc_alvo.png` | Enterprises with `doc_alvo = true` and `false` |

An **enterprise** is counted once per 8-digit CNPJ root, so a company with a matriz
and several filiais counts once. Percentages use all enterprises as the denominator.
The JSON also reports the share of EPP companies (`cod_porte = '03'`) with
`doc_alvo = true`, because `doc_alvo` can only be true for EPP companies.

Charts need matplotlib, which is an optional dependency (`pip install '.[plot]'`);
the Docker image installs it already.

---

## Commands

All commands are thin wrappers around the `cnpj-pipeline` CLI.

| Command | Purpose |
|---|---|
| `docker compose up --build` | Full pipeline plus PostgreSQL |
| `make sample` | Synthetic end-to-end smoke test, no download |
| `make test-real` | Full pipeline against the 2023-05 mirror |
| `make verify` | Print row counts and a sample from the serving view |
| `make plot` | Write metrics (JSON/CSV) and PNG charts to `./reports` |
| `make psql` | Open `psql` in the database container |
| `make down` | Stop containers, keep volumes |
| `make clean` | Stop containers and delete all data volumes |
| `make install` | Create `.venv` and install dev dependencies locally |
| `make lint` | Ruff lint and format check |
| `make test` | Fast unit tests (no network, no database) |
| `make test-integration` | PostgreSQL integration tests |

Inside a container or a local virtualenv:

```bash
cnpj-pipeline run                       # bronze + silver + gold + load
cnpj-pipeline run --partitions 0,1,2
cnpj-pipeline run --all
cnpj-pipeline bronze --partitions 0      # stage only
cnpj-pipeline silver --partitions 0
cnpj-pipeline gold --partitions 0
cnpj-pipeline load --partitions 0
cnpj-pipeline sample
cnpj-pipeline verify
cnpj-pipeline config
```

`config` prints the resolved configuration with the database password redacted.

---

## Configuration

Every setting can come from `.env`, Docker Compose interpolation, or the shell.
The most important variables:

| Variable | Default | Description |
|---|---|---|
| `SOURCE_MODE` | `remote` | `remote`, `mirror` or `local` |
| `CNPJ_BASE_URL` | official endpoint | Used by `remote` |
| `CNPJ_MIRROR_URLS` | empty | Comma-separated mirror base URLs |
| `CNPJ_MIRROR_USER` | empty | HTTP Basic user for mirrors |
| `CNPJ_MIRROR_PASSWORD` | empty | HTTP Basic password for mirrors |
| `SOURCE_DIR` | `./data/incoming` | ZIP drop directory for `local` |
| `PARTITIONS` | `0` | `0`, `0,1,2` or `all` |
| `DATA_DIR` | `./data` | Bronze/silver/gold root (Docker uses `/data`) |
| `FORCE_DOWNLOAD` | `false` | Ignore an existing bronze manifest |
| `HTTP_TIMEOUT` | `120` | Read timeout in seconds |
| `DUCKDB_MEMORY_LIMIT` | `2GB` | DuckDB memory budget; spills to disk above it |
| `DUCKDB_THREADS` | `4` | DuckDB worker threads |
| `REJECT_RATIO_LIMIT` | `0.01` | Fail a dataset when rejected rows exceed 1% |
| `LOG_FORMAT` | `json` | `json` or `text` |
| `POSTGRES_DB` | `cnpj` | Database name |
| `POSTGRES_USER` | `cnpj` | Database user |
| `POSTGRES_PASSWORD` | `cnpj` | Database password — change outside local dev |
| `POSTGRES_PORT` | `5432` | Host port bound to `127.0.0.1` |
| `DATABASE_URL` | built from `PG*` | Optional full DSN; avoids URL-encoding issues |

See [`.env.example`](.env.example) for the annotated list.

### Local mode

Place the three ZIPs in `SOURCE_DIR`:

```text
data/incoming/Empresas0.zip
data/incoming/Socios0.zip
data/incoming/Estabelecimentos0.zip
```

Then set `SOURCE_MODE=local` and run the pipeline. ZIP member names are not
hardcoded: the extractor uses the first file inside the archive.

### Mirror mode

```dotenv
SOURCE_MODE=mirror
CNPJ_MIRROR_URLS=https://arquivos.receitafederal.gov.br/public.php/webdav/2023-05
CNPJ_MIRROR_USER=YggdBLfdninEJX9
CNPJ_MIRROR_PASSWORD=
```

Mirrors are tried in order. Downloads support HTTP `Range` requests, so an
interrupted transfer resumes from the `.part` file.

---

## Data quality

The pipeline does not silently ingest bad rows:

- Invalid CNPJs, missing company names, invalid partner types, invalid portes,
  negative capital and malformed check digits are written to a **quarantine
  Parquet** next to the silver dataset.
- The silver quality report records row counts, reject ratios, duplicate removal,
  masked documents, empty documents and referential orphans.
- A dataset fails when its reject ratio exceeds `REJECT_RATIO_LIMIT`.
- Establishments whose 8-digit root is absent from `Empresas` are excluded from
  gold, exported to `empresa_socios_orphans.parquet`, and fail the run if they
  exceed the same limit.
- Gold reconciliation asserts `gold_rows + orphans == valid_establishments`.
- Exact duplicate partner rows are removed before `qtde_socios` is computed.

All checks and normalization rules are documented in
[docs/data-contracts.md](docs/data-contracts.md).

---

## Delivery guarantees

- **Bronze immutability:** original ZIP bytes are kept and hashed. The manifest
  records member name, sizes, SHA-256 and source headers.
- **Idempotent partitions:** reloading partition `n` deletes only
  `source_partition = n` and re-inserts it in one transaction.
- **Transactional load:** staging table + `COPY` + upsert happen in a single
  PostgreSQL transaction guarded by an advisory lock.
- **Auditability:** `ops.load_runs` and `ops.partition_loads` record every load.
- **Stable contract:** `gold.vw_empresa_socios` exposes exactly the four required
  columns, independent of technical columns in the physical table.

---

## Repository layout

```text
.
├── docker/
│   └── Dockerfile
├── docker-compose.yml
├── docs/
│   ├── architecture.md
│   ├── data-contracts.md
│   └── operations.md
├── src/cnpj_pipeline/
│   ├── cli.py
│   ├── config.py
│   ├── download.py          # bronze
│   ├── silver.py            # typed, validated Parquet
│   ├── gold.py              # establishment-grain aggregation
│   ├── load.py              # PostgreSQL serving layer
│   ├── pipeline.py          # orchestration
│   ├── sample.py            # deterministic synthetic data
│   ├── sql/schema.sql
│   └── utils.py
├── tests/
├── .env.example
├── .env.test.example
├── Makefile
└── pyproject.toml
```

---

## Development

```bash
make install
make lint
make test
```

Integration tests need a disposable PostgreSQL:

```bash
docker compose up -d db
export CNPJ_TEST_DATABASE_URL=postgresql://cnpj:cnpj@localhost:5432/cnpj
make test-integration
```

The code targets **Python 3.15** and pins the Docker base image to
`python:3.15.2-slim-bookworm`. Dependencies are intentionally minimal: DuckDB,
httpx, psycopg 3, pytest and ruff.

CI runs lint, formatting, unit tests, PostgreSQL integration tests and a Docker
image build. See [`.github/workflows/ci.yml`](.github/workflows/ci.yml).

---

## Operations

Full operational guidance, including all ten partitions, disk sizing, reloads,
backups and troubleshooting, is in [docs/operations.md](docs/operations.md).

Quick reference:

```bash
# All ten partitions
docker compose run --rm pipeline run --all

# Reload one partition, forcing a fresh download
docker compose run --rm -e FORCE_DOWNLOAD=true pipeline run --partitions 3

# Inspect audit history
docker compose exec db psql -U cnpj -d cnpj \
  -c "SELECT * FROM ops.load_runs ORDER BY started_at DESC LIMIT 5;"

# Backup the serving table
docker compose exec -T db pg_dump -U cnpj -d cnpj -t gold.empresa_socios > backup.sql
```

---

## Troubleshooting

| Symptom | Likely cause | Action |
|---|---|---|
| Download times out | Official endpoint blocked or slow | Use `SOURCE_MODE=mirror` with `CNPJ_MIRROR_URLS` |
| Process killed / OOM | DuckDB or PostgreSQL exceeds RAM | Lower `DUCKDB_MEMORY_LIMIT`, reduce threads, add RAM/swap |
| No space left | Raw + Parquet + CSV + PostgreSQL copies | Free disk; use a larger `DATA_DIR`; one partition needs ~15 GB |
| `connection refused` | PostgreSQL not ready | The loader waits up to 90 s; check `docker compose logs db` |
| Port 5432 already used | Local PostgreSQL | Set `POSTGRES_PORT=55432` in `.env` |
| Rejected ratio exceeded | Wrong source, truncated file, changed layout | Inspect the quality report and quarantine Parquet |
| Orphans exceeded | `Estabelecimentos` partition does not match `Empresas` | Ensure the same partition/snapshot for all three files |

The official portal is sometimes unavailable outside Brazil. The 2023-05 mirror
profile is provided precisely for that case.

---

## License

MIT. See [LICENSE](LICENSE).

The data belongs to the Brazilian government and is published by the Receita
Federal under its open-data terms. This repository only contains code.
