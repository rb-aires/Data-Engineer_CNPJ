# syntax=docker/dockerfile:1

FROM python:3.15.2-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_NO_CACHE_DIR=1 \
    DATA_DIR=/data \
    SOURCE_DIR=/data/incoming \
    DUCKDB_TEMP_DIR=/data/_duckdb_tmp

WORKDIR /app

COPY pyproject.toml README.md ./
COPY src ./src

RUN pip install --no-cache-dir --root-user-action=ignore ".[plot]" \
    && useradd --create-home --uid 10001 pipeline \
    && mkdir -p /data && chown -R pipeline:pipeline /data /app

USER pipeline

ENTRYPOINT ["cnpj-pipeline"]
CMD ["run"]
