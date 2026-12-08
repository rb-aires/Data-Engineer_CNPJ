-- ---------------------------------------------------------------------------
-- CNPJ pipeline serving schema (PostgreSQL 18+)
--
-- Object layout:
--   gold.empresa_socios    physical table (source of truth)
--   gold.vw_empresa_socios public 4-column view required by the project spec
--   ops.load_runs          one row per pipeline load execution
--   ops.partition_loads    one row per partition loaded by a run
--
-- All statements are idempotent: the pipeline applies them on every load.
-- ---------------------------------------------------------------------------

CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS ops;

CREATE TABLE IF NOT EXISTS gold.empresa_socios (
    cnpj                    VARCHAR(14) PRIMARY KEY,
    -- 8-digit company root, derived from the 14-digit establishment CNPJ.
    cnpj_basico             VARCHAR(8) GENERATED ALWAYS AS (left(cnpj, 8)) STORED,
    qtde_socios             INTEGER NOT NULL CHECK (qtde_socios >= 0),
    flag_socio_estrangeiro  BOOLEAN NOT NULL,
    doc_alvo                BOOLEAN NOT NULL,
    source_partition        SMALLINT NOT NULL CHECK (source_partition BETWEEN 0 AND 9),
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT empresa_socios_cnpj_format
        CHECK (cnpj ~ '^[A-Z0-9]{12}[0-9]{2}$')
);

COMMENT ON TABLE gold.empresa_socios IS
    'Gold CNPJ dataset: one row per 14-digit establishment.';
COMMENT ON COLUMN gold.empresa_socios.qtde_socios IS
    'Number of partners of the 8-digit company root, repeated on every establishment.';
COMMENT ON COLUMN gold.empresa_socios.flag_socio_estrangeiro IS
    'True when the company root has at least one partner with tipo_socio = 3.';
COMMENT ON COLUMN gold.empresa_socios.doc_alvo IS
    'True when the company root has cod_porte = 03 and more than one partner.';

CREATE INDEX IF NOT EXISTS ix_gold_empresa_socios_cnpj_basico
    ON gold.empresa_socios (cnpj_basico);

CREATE INDEX IF NOT EXISTS ix_gold_empresa_socios_doc_alvo
    ON gold.empresa_socios (doc_alvo)
    WHERE doc_alvo;

CREATE OR REPLACE VIEW gold.vw_empresa_socios AS
SELECT cnpj, qtde_socios, flag_socio_estrangeiro, doc_alvo
FROM gold.empresa_socios;

COMMENT ON VIEW gold.vw_empresa_socios IS
    'Public gold contract: cnpj, qtde_socios, flag_socio_estrangeiro, doc_alvo.';

CREATE TABLE IF NOT EXISTS ops.load_runs (
    run_id           TEXT PRIMARY KEY,
    pipeline_version TEXT NOT NULL,
    status           TEXT NOT NULL CHECK (status IN ('running', 'success', 'failed')),
    partitions       TEXT NOT NULL,
    rows_loaded      BIGINT NOT NULL DEFAULT 0,
    started_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at      TIMESTAMPTZ,
    error            TEXT
);

CREATE TABLE IF NOT EXISTS ops.partition_loads (
    id           BIGSERIAL PRIMARY KEY,
    run_id       TEXT NOT NULL REFERENCES ops.load_runs (run_id) ON DELETE CASCADE,
    partition    SMALLINT NOT NULL CHECK (partition BETWEEN 0 AND 9),
    rows_deleted BIGINT NOT NULL,
    rows_loaded  BIGINT NOT NULL,
    loaded_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (run_id, partition)
);
