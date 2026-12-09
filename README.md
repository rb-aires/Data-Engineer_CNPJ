# CNPJ Data Pipeline

[![CI](https://github.com/rb-aires/Data-Engineer_CNPJ/actions/workflows/ci.yml/badge.svg)](https://github.com/rb-aires/Data-Engineer_CNPJ/actions/workflows/ci.yml)

A Dockerized Python data engineering project that extracts the Brazilian public
CNPJ data from the Receita Federal open-data portal, processes it through a
**bronze → silver → gold** medallion architecture, and serves the gold result
from PostgreSQL.

The project is deliberately lean: DuckDB does the file-based transformations,
PostgreSQL is the serving layer, and Docker Compose is the only orchestration
required. It uses two of the three official files (`Empresas` and `Socios`).

---

## What it produces

One **gold row per company**, identified by its 8-digit CNPJ root (`cnpj_basico`).
The PostgreSQL view `gold.vw_empresa_socios` exposes:

| Column | Type | Meaning |
|---|---|---|
| `cnpj_basico` | string (8) | 8-digit CNPJ root of the company |
| `qtde_socios` | integer | Number of partners (`Socios` rows) of the company |
| `flag_socio_estrangeiro` | boolean | The company has at least one partner with `tipo_socio = 3` (foreign) |
| `doc_alvo` | boolean | `cod_porte = '03'` (EPP) **and** `qtde_socios > 1` |

The Parquet and CSV gold files also carry `cod_porte`, which the reports use.

Why the company root and not the 14-digit establishment: the company-level
questions (how many companies have foreign partners, how many match `doc_alvo`)
do not need branch data, and `Estabelecimentos` was not needed for them. Dropping
it made the pipeline smaller and faster. See [docs/architecture.md](docs/architecture.md).

---

## Architecture

```mermaid
flowchart LR
    RFB["Receita Federal<br/>Empresas0-9, Socios0-9"] --> B

    subgraph B["Bronze — immutable raw"]
        B1["ZIP + extracted CSV<br/>SHA-256 + manifest<br/>Latin-1, semicolon, no header"]
    end

    B --> S

    subgraph S["Silver — typed and validated, per partition"]
        S1["Empresas: typed, capital parsed<br/>Socios: normalized documents, deduplicated"]
        S2["Parquet + rejected-row quarantine<br/>quality report JSON"]
    end

    S --> G

    subgraph G["Gold — one row per company root, all partitions"]
        G1["Empresas LEFT JOIN partner aggregates<br/>doc_alvo rule"]
        G2["Parquet + CSV staging<br/>summary JSON with completeness flag"]
    end

    G --> P["PostgreSQL 18<br/>gold.empresa_socios<br/>gold.vw_empresa_socios"]
```

### Why gold reads all partitions

The official files are split into ten partitions, but the split does not follow
the company root. In the 2023-05 snapshot, only about 21% of the company roots
that appear in `Socios` partition 0 also appear in `Empresas` partition 0. A
company can have its partners in one partition and its record in another.

For that reason, gold is built **once, from every partition requested in the
run**, and the result is marked `complete` only when all ten partitions are
included. A partial run is useful for testing but gives partial counts.

### Medallion responsibilities

| Layer | Storage | Responsibility |
|---|---|---|
| Bronze | Raw ZIP + extracted CSV + JSON manifest | Download safely, verify, extract, checksum, keep original bytes |
| Silver | Parquet + JSON quality report + quarantine Parquet | Transcode to UTF-8, type columns, normalize CNPJs/documents/capital, validate, deduplicate |
| Gold | Parquet + CSV + JSON summary | Join companies to partner aggregates across partitions, apply `doc_alvo` |
| Serving | PostgreSQL | Transactional full replacement, indexed, with a stable four-column view |

Full rationale and invariants: [docs/architecture.md](docs/architecture.md).

---

## Quick start

### Requirements

- Docker Engine with Compose v2 (on Fedora with Podman: `sudo dnf install docker-compose podman-docker`)
- Roughly **20 GB of free disk** for all ten partitions (estimate: download, bronze, silver, gold)
- Network access to the Receita Federal endpoint or a mirror

### Run with Docker

```bash
git clone https://github.com/rb-aires/Data-Engineer_CNPJ.git
cd Data-Engineer_CNPJ
docker compose up --build
```

Without a `.env` file, the defaults are: official source, partition `0` only,
and PostgreSQL at `localhost:5432` (database, user and password `cnpj`).

For the complete market view, process all ten partitions:

```bash
PARTITIONS=all docker compose up --build
```

Or set `PARTITIONS=all` in `.env`. The pipeline container exits when the run
finishes; PostgreSQL keeps running so you can query it. Press `Ctrl-C` to stop
the stack, or run detached with `docker compose up --build -d`.

### Query the result

```bash
docker compose exec db psql -U cnpj -d cnpj
```

```sql
-- The public contract: four columns
SELECT * FROM gold.vw_empresa_socios WHERE doc_alvo ORDER BY qtde_socios DESC LIMIT 20;

-- Share of companies with at least one foreign partner
SELECT round(100.0 * count(*) FILTER (WHERE flag_socio_estrangeiro) / count(*), 2)
FROM gold.vw_empresa_socios;
```

### Metrics and charts

After a successful run, generate the metrics and two PNG charts:

```bash
make plot
```

The command reads the gold Parquet directly, so PostgreSQL does not need to be
running. Results are copied to `./reports/`:

| File | Content |
|---|---|
| `insights.json` | All metrics, the partitions used, and the `complete` flag |
| `insights.csv` | Counts and percentages in table form |
| `international_partners.png` | Companies with and without a foreign partner |
| `doc_alvo.png` | Companies with `doc_alvo = true` and `false` |

Percentages use all companies as the denominator. The JSON also reports the
share of EPP companies (`cod_porte = '03'`) with `doc_alvo = true`, because
`doc_alvo` can only be true for EPP companies. Charts are titled `PARTIAL` when
the gold data does not cover all partitions.

Charts need matplotlib, an optional dependency (`pip install '.[plot]'`); the
Docker image installs it.

### Smoke test without downloading

```bash
make sample
```

`make sample` generates a deterministic synthetic dataset (200 companies with
partners, foreign partners, masked CPFs, rejected rows, a duplicate partner and an
orphan partner row), runs the full pipeline, and prints the serving statistics.
This is the fastest way to confirm Docker and PostgreSQL work. Its gold result is
marked partial because it covers one partition.

### Validate against real public data (2023-05 snapshot)

```bash
make test-real
```

This uses [`.env.test.example`](.env.test.example): the WebDAV mirror of the
May 2023 snapshot, with all partitions. It is ideal for an end-to-end validation
but is **not current data**.

---

## Commands

Global options (`--all`, `--partitions`, `--source-mode`, `--log-format`,
`--run-id`, `--env-file`) work before or after the subcommand, so `--all run` and
`run --all` are equivalent.

| Command | Purpose |
|---|---|
| `docker compose up --build` | Full pipeline plus PostgreSQL, using `PARTITIONS` |
| `docker compose run --rm pipeline --all run` | Process all ten partitions with the running stack |
| `make sample` | Synthetic end-to-end smoke test, no download |
| `make test-real` | Full pipeline against the 2023-05 mirror |
| `make plot` | Write metrics (JSON/CSV) and PNG charts to `./reports` |
| `make verify` | Print row counts and a sample from the serving view |
| `make psql` | Open `psql` in the database container |
| `make down` | Stop containers, keep volumes |
| `make clean` | Stop containers and delete all data volumes |

Inside the image (`docker compose run --rm pipeline ...`), the stages are:

```text
run        bronze + silver (each partition), gold (once), load
bronze     download and extract only
silver     typed Parquet per partition
gold       company-root gold dataset from all requested partitions
load       replace gold.empresa_socios in one transaction
sample     write a synthetic dataset
verify     print serving-database statistics
insights   write metrics and charts (reports)
config     print the resolved configuration (secrets redacted)
```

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
| `PARTITIONS` | `0` | `0`, `0,1,2` or `all` (use `all` for a complete gold dataset) |
| `DATA_DIR` | `./data` | Bronze/silver/gold root (Docker uses `/data`) |
| `FORCE_DOWNLOAD` | `false` | Ignore an existing bronze manifest |
| `HTTP_TIMEOUT` | `120` | Read timeout in seconds |
| `DUCKDB_MEMORY_LIMIT` | `2GB` | DuckDB memory budget; spills to disk above it |
| `DUCKDB_THREADS` | `4` | DuckDB worker threads |
| `REJECT_RATIO_LIMIT` | `0.01` | Fail when rejected rows or duplicated company roots exceed 1% (orphans are reported, not failed) |
| `LOG_FORMAT` | `json` | `json` or `text` |
| `POSTGRES_DB` | `cnpj` | Database name |
| `POSTGRES_USER` | `cnpj` | Database user |
| `POSTGRES_PASSWORD` | `cnpj` | Database password — change outside local dev |
| `POSTGRES_PORT` | `5432` | Host port bound to `127.0.0.1` |
| `DATABASE_URL` | built from `PG*` | Optional full DSN; avoids URL-encoding issues |

See [`.env.example`](.env.example) for the annotated list.

### Local mode

Place the ZIPs in `SOURCE_DIR`, one per partition and dataset:

```text
data/incoming/Empresas0.zip
data/incoming/Socios0.zip
```

Then set `SOURCE_MODE=local`. ZIP member names are not hardcoded: the extractor
uses the first file inside each archive.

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

- Invalid CNPJ roots, missing company names, unknown portes, invalid partner
  types and malformed capital values are written to a **quarantine Parquet**
  next to the silver dataset.
- Raw files are transcoded from Latin-1 to UTF-8 before parsing. NUL bytes are
  removed and C1 control bytes are kept; both counts appear in the quality report.
- The silver quality report records row counts, reject ratios, duplicate removal
  and masked documents.
- A dataset fails when its reject ratio exceeds `REJECT_RATIO_LIMIT`.
- A company root repeated inside one `Empresas` partition stops the run. A root
  repeated across partitions is also a failure, once the duplicate ratio exceeds the limit.
- Partner rows whose company root is absent from every `Empresas` partition are
  counted as orphans and reported in `gold/summary.json` and the run log. They do
  not stop the run; a warning is logged when the ratio exceeds `REJECT_RATIO_LIMIT`.
- Exact duplicate partner rows are removed before `qtde_socios` is computed.

Every rule is documented in [docs/data-contracts.md](docs/data-contracts.md).

---

## Delivery guarantees

- **Bronze immutability:** original ZIP bytes are kept and hashed. The manifest
  records the member name, sizes and SHA-256.
- **Transactional load:** the gold table is replaced in a single PostgreSQL
  transaction guarded by an advisory lock. Readers see the old or the new
  complete dataset, never a partial one.
- **Partial loads are protected:** a load whose gold build covers only some
  partitions will not replace a table last loaded from all ten partitions. It
  stops before any work with a clear message. Use `--allow-partial` to override it
  deliberately. A refused `load` is recorded as `failed` in `ops.load_runs`; a `run` refused at its start writes no audit row because no work was done.
- **Auditability:** `ops.load_runs` records every load with its partitions and status.
- **Stable contract:** `gold.vw_empresa_socios` exposes exactly four columns.
- **Rerunnable:** every stage can be repeated; outputs are replaced atomically.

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
│   ├── cli.py               # command-line interface
│   ├── config.py            # settings from environment and .env
│   ├── download.py          # bronze: download, extract, manifest
│   ├── silver.py            # UTF-8 transcoding, typed and validated Parquet
│   ├── gold.py              # company-root gold across partitions
│   ├── load.py              # PostgreSQL serving layer
│   ├── insights.py          # metrics and charts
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
httpx, psycopg 3, pytest and ruff; matplotlib is optional for charts.

CI runs lint, formatting, unit tests, PostgreSQL integration tests and a Docker
image build. See [`.github/workflows/ci.yml`](.github/workflows/ci.yml).

---

## Operations

Full operational guidance, including disk sizing, reloads, backups and
troubleshooting, is in [docs/operations.md](docs/operations.md).

Quick reference:

```bash
# All ten partitions, with the stack running
docker compose run --rm pipeline --all run

# Rebuild one partition from a fresh download, then the complete gold dataset
docker compose run --rm -e FORCE_DOWNLOAD=true pipeline --partitions 3 run

# Inspect audit history
docker compose exec db psql -U cnpj -d cnpj \
  -c "SELECT * FROM ops.load_runs ORDER BY started_at DESC LIMIT 5;"

# Backup the serving table
docker compose exec -T db pg_dump -U cnpj -d cnpj -t gold.empresa_socios > backup.sql
```

---

## License

MIT. See [LICENSE](LICENSE).
