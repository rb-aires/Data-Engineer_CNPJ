-- ---------------------------------------------------------------------------
-- CNPJ pipeline serving schema (PostgreSQL 18+)
--
-- Object layout:
--   gold.empresa_socios    physical table: one row per 8-digit company root
--   gold.vw_empresa_socios public four-column view
--   ops.load_runs          one row per pipeline load execution
--
-- Statements are idempotent. Each load replaces the table contents in a single
-- transaction, so readers see either the previous or the new complete dataset.
-- ---------------------------------------------------------------------------

CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS ops;

CREATE TABLE IF NOT EXISTS gold.empresa_socios (
    cnpj_basico             VARCHAR(8) PRIMARY KEY,
    cod_porte               VARCHAR(2) NOT NULL,
    qtde_socios             INTEGER NOT NULL CHECK (qtde_socios >= 0),
    flag_socio_estrangeiro  BOOLEAN NOT NULL,
    doc_alvo                BOOLEAN NOT NULL,
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT empresa_socios_cnpj_basico_format
        CHECK (cnpj_basico ~ '^[A-Z0-9]{8}$')
);

COMMENT ON TABLE gold.empresa_socios IS
    'Gold CNPJ dataset: one row per 8-digit company root (empresa).';
COMMENT ON COLUMN gold.empresa_socios.qtde_socios IS
    'Number of partners (socios) of the company root.';
COMMENT ON COLUMN gold.empresa_socios.flag_socio_estrangeiro IS
    'True when the company has at least one partner with tipo_socio = 3 (foreign).';
COMMENT ON COLUMN gold.empresa_socios.doc_alvo IS
    'True when cod_porte = 03 and the company has more than one partner.';

CREATE INDEX IF NOT EXISTS ix_gold_empresa_socios_doc_alvo
    ON gold.empresa_socios (doc_alvo)
    WHERE doc_alvo;

CREATE OR REPLACE VIEW gold.vw_empresa_socios AS
SELECT cnpj_basico, qtde_socios, flag_socio_estrangeiro, doc_alvo
FROM gold.empresa_socios;

COMMENT ON VIEW gold.vw_empresa_socios IS
    'Public gold contract: cnpj_basico, qtde_socios, flag_socio_estrangeiro, doc_alvo.';

CREATE TABLE IF NOT EXISTS ops.load_runs (
    run_id           TEXT PRIMARY KEY,
    pipeline_version TEXT NOT NULL,
    status           TEXT NOT NULL CHECK (status IN ('running', 'success', 'failed')),
    partitions       TEXT NOT NULL,
    complete         BOOLEAN,
    rows_loaded      BIGINT NOT NULL DEFAULT 0,
    started_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at      TIMESTAMPTZ,
    error            TEXT
);

ALTER TABLE ops.load_runs ADD COLUMN IF NOT EXISTS complete BOOLEAN;
