# Operations

Commands, sizing, reloads, backups and troubleshooting for running the pipeline.
The design is in [architecture.md](architecture.md); the field rules are in
[data-contracts.md](data-contracts.md).

## 1. First run

```bash
docker compose up --build              # partition 0 only (partial)
PARTITIONS=all docker compose up --build   # all ten partitions (complete)
```

What happens, in order:

1. PostgreSQL 18 starts and passes its health check.
2. The pipeline downloads `Empresas<n>.zip` and `Socios<n>.zip` for each partition
   from the configured source, verifies them, and extracts the CSVs (bronze).
3. Silver transforms each partition, quarantining rejected rows.
4. Gold builds one row per company across all requested partitions.
5. The load replaces `gold.empresa_socios` in one transaction.

Expected log outcome: `"status": "success"` in the run summary, and
`"complete": true` only when all ten partitions were processed.

## 2. Sources

The default source is the official endpoint, `https://dadosabertos.rfb.gov.br/CNPJ`.
If it is unreachable from your network, switch to the public mirror in
[`.env.test.example`](../.env.test.example):

```bash
cp .env.test.example .env.test
docker compose --env-file .env.test up --build
```

For a mirror with its own URL, set `SOURCE_MODE=mirror` and
`CNPJ_MIRROR_URLS` (see the README). For files you already have, use
`SOURCE_MODE=local` and place them in `SOURCE_DIR`.

## 3. Commands

Global options (`--all`, `--partitions`, `--source-mode`, `--run-id`,
`--log-format`) may come before or after the subcommand.

```bash
# Full pipeline, all partitions, with the stack running
docker compose run --rm pipeline --all run

# Only some partitions (partial result, marked incomplete)
docker compose run --rm pipeline --partitions 0,1,2 run

# Deliberately replace a complete serving table with a partial result
docker compose run --rm pipeline --partitions 0 --allow-partial run

# Individual stages, for recovery
docker compose run --rm pipeline --all bronze
docker compose run --rm pipeline --all silver
docker compose run --rm pipeline --all gold
docker compose run --rm pipeline load

# Metrics and charts (no database needed)
make plot
```

## 4. Disk and time

Sizes below are estimates from the official 2023-05 snapshot. Measure your own run.

| Item | Size |
|---|---|
| Compressed downloads, all partitions (`Empresas` + `Socios`) | about 1.6 GB |
| Extracted CSVs (bronze) | several GB |
| Temporary UTF-8 copy (deleted after each dataset) | up to about 1 GB per partition |
| Silver Parquet, all partitions | a few GB |
| Gold Parquet and CSV | a few hundred MB |

Plan for roughly **20 GB** free in the Docker volumes. The temporary copies need
the free space at the moment they are created, so keep headroom.

Memory: DuckDB uses `DUCKDB_MEMORY_LIMIT` (default 2 GB) and spills to
`DUCKDB_TEMP_DIR`. Raise the limit on machines with more RAM for the gold step.

## 5. Reloads and recovery

The gold table is replaced as a whole, so reloads are simple:

- **Repeat the load** without reprocessing: `docker compose run --rm pipeline load`.
- **Rebuild gold** after changing silver: `docker compose run --rm pipeline --all gold`,
  then `load`.
- **Fresh download** of one partition: `docker compose run --rm -e FORCE_DOWNLOAD=true pipeline --partitions 3 bronze`,
  then the silver, gold and load stages for all partitions.

A failed run leaves bronze and silver files in place. The next run skips
downloads that already have a valid manifest, so it does not start over.

## 6. Schema migration from the establishment design

The earlier version stored one row per 14-digit establishment in the same
schema. The current table has a different primary key, so drop the old schema
once before the first load of this version:

```bash
docker compose exec db psql -U cnpj -d cnpj \
  -c "DROP SCHEMA IF EXISTS gold CASCADE; DROP SCHEMA IF EXISTS ops CASCADE;"
```

This deletes only the serving database. Bronze and silver files are untouched.
The old `Estabelecimentos` downloads can be removed to free disk space:

```bash
docker compose run --rm --entrypoint sh pipeline \
  -c 'rm -rf /data/bronze/estabelecimentos /data/silver/estabelecimentos /data/silver/_rejected/estabelecimentos'
```

## 7. Reading the results

Query the serving table:

```bash
docker compose exec db psql -U cnpj -d cnpj
```

```sql
SELECT count(*) AS companies,
       count(*) FILTER (WHERE flag_socio_estrangeiro) AS with_foreign_partner,
       count(*) FILTER (WHERE doc_alvo) AS doc_alvo_true
FROM gold.vw_empresa_socios;

SELECT * FROM ops.load_runs ORDER BY started_at DESC LIMIT 5;
```

Read the gold files (copies from the pipeline volume):

```bash
docker compose run --rm --entrypoint sh pipeline -c 'ls -l /data/gold && cat /data/gold/summary.json'
docker compose cp pipeline:/data/gold/empresa_socios.parquet .
```

`summary.json` shows the partitions used and whether the build is `complete`.

## 8. Backups

```bash
# Plain SQL, the gold table only
docker compose exec -T db pg_dump -U cnpj -d cnpj -t gold.empresa_socios > gold-$(date +%F).sql

# Restore into an empty database
cat gold-2026-01-01.sql | docker compose exec -T db psql -U cnpj -d cnpj

# Custom format, whole database
docker compose exec -T db pg_dump -U cnpj -d cnpj -Fc -f /tmp/cnpj.dump
docker compose cp db:/tmp/cnpj.dump ./cnpj.dump
```

The gold table can always be rebuilt from bronze, so backups are a convenience
for the serving layer, not the only copy of the data.

## 9. Security

- Change `POSTGRES_PASSWORD` outside local development, and do not commit `.env`.
- The database port is bound to `127.0.0.1` by default.
- The pipeline runs as uid `10001`, not root.
- Mirror credentials are read from the environment and redacted in `config` output.

## 10. Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `docker: command not found` on Fedora | Podman without the Docker shim | `sudo dnf install docker-compose podman-docker` |
| `failed to connect to the docker API` | Rootless Podman socket not running | `systemctl --user enable --now podman.socket` |
| Database restarts with "PostgreSQL 18+ ... unused mount" | Volume mounted at the PG 17 path | Mount at `/var/lib/postgresql` (already in `docker-compose.yml`) |
| Download timeouts from the official site | Network blocks or throttles the endpoint | Use `SOURCE_MODE=mirror` (see §2) |
| `File is not latin-1 encoded` | Raw file contains bytes DuckDB's Latin-1 reader rejects | Fixed by UTF-8 transcoding in silver; rerun silver |
| `duplicated CNPJ roots` | One `Empresas` partition repeats a company root | Inspect the file; the run stops rather than guessing |
| `appear in more than one partition` | A root is in two `Empresas` partitions | Check that all partitions come from the same snapshot |
| Warning: orphan ratio above limit | Partner rows whose company is in no `Empresas` partition (reported, not fatal) | Read `orphan_socios` in `gold/summary.json`; check the snapshot if it is unexpectedly high |
| `refusing to replace the complete serving table` | A partial build would overwrite a complete table | Run all partitions, or add `--allow-partial` if the partial result is intended |
| `No gold data` in `insights` | Gold stage never completed | Run the pipeline first |
| `Serving schema not found` in `verify` | Load has not run | Run `load` or `run` |
| Disk full during silver | Temporary UTF-8 copy needs free space | Free space or move the Docker data root |

## 11. Shutdown

```bash
docker compose down          # stop containers, keep data
docker compose down -v       # stop and delete downloads and the database
```
