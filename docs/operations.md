# Operations

This guide covers running the pipeline for real, sizing the host, reloading
partitions, inspecting the serving database and recovering from failures.

## 1. Prerequisites

- Docker Engine 24+ with the Compose plugin (`docker compose version`).
- Linux x86-64 or arm64. The image is built from `python:3.15.2-slim-bookworm`.
- A user allowed to run containers and bind `127.0.0.1:5432`.
- Network access to the Receita Federal endpoint or a mirror.
- Disk and RAM sized as described in section 3.

No Python installation is required on the host for the Docker workflow.

## 2. First run

```bash
git clone https://github.com/rb-aires/Data-Engineer_CNPJ.git
cd Data-Engineer_CNPJ
docker compose up --build
```

What happens:

1. PostgreSQL 18 starts and becomes healthy.
2. The pipeline image is built.
3. `cnpj-pipeline run` downloads `Empresas0.zip`, `Socios0.zip` and
   `Estabelecimentos0.zip` from the official endpoint.
4. Bronze, silver and gold run for partition `0`.
5. Gold is loaded into PostgreSQL in one transaction per partition.
6. The pipeline container exits with status `0`; PostgreSQL keeps running.

To keep the stack in the background:

```bash
docker compose up --build -d
docker compose logs -f pipeline
```

Stop the stack without losing data:

```bash
docker compose down
```

Delete containers **and** the PostgreSQL and pipeline volumes:

```bash
docker compose down --volumes
```

> `docker compose down --volumes` is destructive: it removes downloaded
> artifacts and the serving table. Use it deliberately.

## 3. Sizing

Per partition, one run produces roughly:

| Artifact | Approximate size |
|---|---|
| Raw ZIPs (3 files) | 1.4 GB |
| Extracted CSVs | 4.7 GB |
| Silver Parquet | 1.5 GB |
| Gold Parquet + CSV | 1.5 GB |
| **Peak during a run** | **~10–15 GB** |

A safe minimum for one partition is **15 GB of free disk**, plus the PostgreSQL
volume. All ten partitions need roughly **10× that** if you keep every artifact
and add the serving table, so plan for **150–200 GB**.

Memory:

- 4 GB is enough to try partition `0` with `DUCKDB_MEMORY_LIMIT=2GB` and
  `DUCKDB_THREADS=2`.
- 8–16 GB is comfortable for one partition at default settings.
- For `--all`, process partitions sequentially (the default) rather than in
  parallel. DuckDB spills to `DUCKDB_TEMP_DIR`, which must be on the data
  volume, not a small tmpfs.

The serving table is approximately 60 million rows for the full current
snapshot. With indexes, plan for 15–30 GB in PostgreSQL, more if you keep long
audit history or database backups on the same host.

## 4. Processing all partitions

The official dataset is split into ten partitions. Partitions are independent
and idempotent.

```bash
docker compose run --rm pipeline run --all
```

or:

```bash
PARTITIONS=all docker compose up --build
```

Partitions are processed sequentially. Each partition commits its own database
transaction. If partition `7` fails, partitions `0..6` remain loaded, and
rerunning `run --partitions 7` is safe.

You can also process a subset:

```bash
docker compose run --rm pipeline run --partitions 2,3,4
```

## 5. Configuration

All settings can be supplied through `.env`, Compose interpolation or
environment variables. See [`.env.example`](../.env.example) for the annotated
list. The most operationally relevant ones:

| Variable | Default | Notes |
|---|---|---|
| `SOURCE_MODE` | `remote` | `remote`, `mirror`, `local` |
| `PARTITIONS` | `0` | `0`, `0,1,2`, `all` |
| `DATA_DIR` | `./data` (`/data` in Docker) | All artifacts |
| `FORCE_DOWNLOAD` | `false` | Ignore the bronze manifest |
| `DUCKDB_MEMORY_LIMIT` | `2GB` | Raise for speed, lower to avoid OOM |
| `DUCKDB_THREADS` | `4` | Usually equal to available cores |
| `REJECT_RATIO_LIMIT` | `0.01` | Fail a dataset above 1% rejects |
| `POSTGRES_PORT` | `5432` | Bound to `127.0.0.1` only |
| `POSTGRES_PASSWORD` | `cnpj` | Change outside local development |
| `LOG_FORMAT` | `json` | `json` for ingestion, `text` for humans |

### Change the database password

```bash
POSTGRES_PASSWORD='a-long-secret' docker compose up --build
```

If the PostgreSQL volume already exists, changing `POSTGRES_PASSWORD` does not
change the role password inside it. For an existing volume, either keep the old
password in the environment or rotate it explicitly:

```bash
docker compose exec db psql -U cnpj -d cnpj \
  -c "ALTER ROLE cnpj WITH PASSWORD 'a-long-secret';"
```

### Change the host port

```bash
POSTGRES_PORT=55432 docker compose up --build
```

The port is bound to `127.0.0.1`, not all interfaces. Do not expose PostgreSQL
publicly without a TLS-terminating proxy and a firewall.

## 6. Local source mode

Useful when the download is slow, the endpoint is blocked, or files are
provided by another team.

```bash
mkdir -p data/incoming
cp /media/cnpj/Empresas0.zip \
   /media/cnpj/Socios0.zip \
   /media/cnpj/Estabelecimentos0.zip \
   data/incoming/

SOURCE_MODE=local FORCE_DOWNLOAD=true docker compose up --build
```

The extractor takes the first non-directory member of each ZIP. Member names do
not need to match a pattern.

With `FORCE_DOWNLOAD=false`, bronze is skipped when the manifest, ZIP and
extracted CSV already exist. Use `FORCE_DOWNLOAD=true` after replacing a ZIP in
place, because the manifest is what marks a partition as complete.

## 7. Mirror mode

The official portal is occasionally unreachable from outside Brazil. A public
historical snapshot from May 2023 is available:

```bash
cp .env.test.example .env.test
docker compose --env-file .env.test up --build
```

Or use the Make target:

```bash
make test-real
```

The mirror profile is:

```dotenv
SOURCE_MODE=mirror
CNPJ_MIRROR_URLS=https://arquivos.receitafederal.gov.br/public.php/webdav/2023-05
CNPJ_MIRROR_USER=YggdBLfdninEJX9
CNPJ_MIRROR_PASSWORD=
```

Multiple mirrors can be listed comma-separated; they are tried in order. An
empty Basic-auth password is supported for public Nextcloud shares.

> The 2023-05 snapshot is for validation and demos. It is **not** current
> production data. Use `SOURCE_MODE=remote` for current data.

## 8. Idempotent reloads

Bronze, silver and gold overwrite their partition artifacts. The database load
deletes and reinserts only the partitions being loaded.

Force a fresh download of partition `3`:

```bash
docker compose run --rm -e FORCE_DOWNLOAD=true pipeline run --partitions 3
```

Rebuild silver and gold from existing bronze without downloading:

```bash
docker compose run --rm pipeline silver --partitions 3
docker compose run --rm pipeline gold --partitions 3
docker compose run --rm pipeline load --partitions 3
```

Load one or more already-built partitions without touching the network:

```bash
docker compose run --rm pipeline load --partitions 0,1
```

The `load` command reads the gold CSV staged at
`/data/gold/partition=<n>/empresa_socios.csv`.

## 9. Inspecting results

Open `psql`:

```bash
docker compose exec db psql -U cnpj -d cnpj
```

Useful queries:

```sql
-- Contract row count
SELECT count(*) FROM gold.vw_empresa_socios;

-- Target population
SELECT count(*)
FROM gold.vw_empresa_socios
WHERE doc_alvo;

-- Top targets
SELECT cnpj, qtde_socios
FROM gold.vw_empresa_socios
WHERE doc_alvo
ORDER BY qtde_socios DESC
LIMIT 50;

-- Foreign-partner companies
SELECT count(*)
FROM gold.vw_empresa_socios
WHERE flag_socio_estrangeiro;

-- Rows per partition and freshness
SELECT source_partition, count(*), max(updated_at)
FROM gold.empresa_socios
GROUP BY source_partition
ORDER BY source_partition;

-- Audit history
SELECT run_id, status, partitions, rows_loaded, started_at, finished_at
FROM ops.load_runs
ORDER BY started_at DESC
LIMIT 10;

-- Per-partition load details
SELECT * FROM ops.partition_loads
ORDER BY started_at DESC
LIMIT 20;
```

Or use the CLI wrapper:

```bash
docker compose run --rm pipeline verify
```

`verify` prints total rows, `doc_alvo` and foreign-partner counts, rows per
partition, the last update timestamp, the last load run and a small sample.

## 10. Logs and artifacts

Container logs are JSON by default (one object per line) on stderr; command
results are printed as JSON on stdout. Docker captures both:

```bash
docker compose logs pipeline
docker compose logs -f pipeline
docker compose logs db
```

Use `LOG_FORMAT=text` for readable local runs.

Artifacts live in the `pipeline_data` volume mounted at `/data`:

```text
/data/
  bronze/<dataset>/partition=<n>/...
  silver/<dataset>/partition=<n>/...
  silver/_rejected/<dataset>/partition=<n>/...
  silver/_quality/partition=<n>/report.json
  gold/partition=<n>/...
  _logs/<run_id>/run_summary.json
```

Inspect without starting a shell in the image:

```bash
docker compose run --rm --entrypoint sh pipeline -c 'find /data -maxdepth 4 -type f | sort | head'
```

Copy the quality report to the host:

```bash
docker compose cp pipeline:/data/silver/_quality/partition=0/report.json .
```

To keep artifacts on the host instead of a named volume, replace the
`pipeline_data:/data` mapping in `docker-compose.yml` with a bind mount:

```yaml
volumes:
  - ./data:/data
```

Make sure the container user (`uid 10001`) can write to the directory, or run
the container as your own user with `user: "${UID}:${GID}"`.

## 11. Backups

Logical backup of the serving schema:

```bash
docker compose exec -T db pg_dump -U cnpj -d cnpj \
  --schema=gold --schema=ops \
  > cnpj-gold-$(date +%F).sql
```

Restore:

```bash
cat cnpj-gold-2026-01-01.sql | \
  docker compose exec -T db psql -U cnpj -d cnpj
```

Physical backup with `pg_dump -Fc`:

```bash
docker compose exec -T db pg_dump -U cnpj -d cnpj -Fc -f /tmp/cnpj.dump
docker compose cp db:/tmp/cnpj.dump ./cnpj.dump
```

Because the gold data is reproducible from bronze, a backup is only strictly
needed for the serving table and audit history. Keep bronze artifacts if you
want to avoid a re-download.

## 12. Failure recovery

| Symptom | Cause | Action |
|---|---|---|
| `Download ... failed after 3 attempts` | Endpoint down or blocked | Retry; switch to a mirror; use `SOURCE_MODE=local` |
| `Invalid ZIP` | Truncated or HTML error page saved as `.zip` | Delete the `.part`/ZIP and rerun with `FORCE_DOWNLOAD=true` |
| `Quality threshold exceeded` | Wrong snapshot, changed layout, mixed partitions | Inspect `report.json` and the rejected Parquet; verify filenames |
| `duplicated root CNPJs` | Two `Empresas` files for one partition, or a corrupt source | Remove the duplicate source and rerun |
| `duplicated full CNPJs` | Two establishment rows for the same 14-digit CNPJ | Inspect the rejected Parquet; the source is not deduplicated silently |
| Orphan ratio exceeded | `Estabelecimentos` and `Empresas` from different snapshots | Use files from the same release and partition |
| `PostgreSQL did not become ready in 90s` | Database still starting or wrong DSN | Check `docker compose logs db`; verify `PG*`/`DATABASE_URL` |
| `connection refused` on host port | Port conflict or database stopped | Set `POSTGRES_PORT=55432`; restart `db` |
| Container killed (exit 137) | OOM | Lower `DUCKDB_MEMORY_LIMIT` and `DUCKDB_THREADS`; add swap/RAM |
| `No space left on device` | Artifacts + PostgreSQL + backups | Free space; raise the data volume; prune old partitions |

A failed load leaves the previous partition content intact because the delete,
`COPY` and upsert happen in one transaction. A crash after the run record is
inserted leaves a `running` or `failed` row in `ops.load_runs`, which is the
first place to look.

### Recover from a failed partition load

```bash
# See the failure
docker compose exec db psql -U cnpj -d cnpj \
  -c "SELECT run_id, status, error FROM ops.load_runs ORDER BY started_at DESC LIMIT 3;"

# Rebuild and reload just that partition
docker compose run --rm pipeline run --partitions 5
```

### Recover from a bad bronze file

```bash
docker compose run --rm -e FORCE_DOWNLOAD=true pipeline run --partitions 5
```

Removing the manifest is equivalent but less explicit:

```bash
docker compose run --rm --entrypoint sh pipeline \
  -c 'rm -f /data/bronze/*/partition=5/manifest.json'
```

## 13. Performance tuning

- Raise `DUCKDB_THREADS` to the number of physical cores available to the
  container.
- Raise `DUCKDB_MEMORY_LIMIT` if the host has spare RAM; DuckDB will then avoid
  spilling.
- Keep `DUCKDB_TEMP_DIR` on the same fast disk as `/data`.
- Process partitions sequentially. Running two partitions in parallel doubles
  peak memory and I/O with little wall-clock benefit on one disk.
- `COPY` is already used for the database load; the bottleneck is usually
  reading and writing Parquet, not PostgreSQL.
- Use SSD/NVMe storage. The pipeline writes several gigabytes per partition.

## 14. Security and production notes

- The Compose file binds PostgreSQL to `127.0.0.1` only. Keep it that way.
- Change `POSTGRES_PASSWORD` for anything beyond local development.
- The pipeline container runs as a non-root user (`uid 10001`).
- Mirror credentials are passed as environment variables; do not commit a
  `.env` containing secrets.
- The data is public, but partner CPFs may be partially masked and are still
  personal data. Apply your organization's data-governance rules before
  exposing `documento_socio` or any derived personal attributes.
- The serving view deliberately exposes only the four contract columns. Add
  further columns through a new view rather than widening the contract.

## 15. CI and local development

CI (`.github/workflows/ci.yml`) runs:

1. `ruff check` and `ruff format --check`.
2. Unit tests without network or database.
3. PostgreSQL integration tests against a service container.
4. A synthetic CLI end-to-end run (`sample`, `run`, `verify`).
5. Docker image build and `docker compose config`.

Locally:

```bash
make install
make lint
make test

docker compose up -d db
export CNPJ_TEST_DATABASE_URL=postgresql://cnpj:cnpj@localhost:5432/cnpj
make test-integration
```

The synthetic smoke test does not need a network:

```bash
make sample
```
