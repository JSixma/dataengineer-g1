-- Se ejecuta una sola vez, cuando el volumen de PostgreSQL está vacío.
-- La base "wikipedia" ya la crea la imagen con POSTGRES_DB=wikipedia.

CREATE DATABASE airflow OWNER airflow;

\connect wikipedia

CREATE SCHEMA IF NOT EXISTS raw AUTHORIZATION airflow;

-- Bronze: una fila por respuesta de la API (proyecto + día).
-- El JSON completo se guarda en payload; nunca se modifica ni se borra.
CREATE TABLE IF NOT EXISTS raw.pageviews_top (
    id                  bigserial PRIMARY KEY,
    project             text        NOT NULL,
    request_date        date        NOT NULL,
    payload             jsonb       NOT NULL,
    source              text        NOT NULL CHECK (source IN ('api', 'respaldo')),
    batch_id            text        NOT NULL,
    extracted_at        timestamptz NOT NULL DEFAULT now(),
    ingestion_timestamp timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS ix_pageviews_top_project_date
    ON raw.pageviews_top (project, request_date);

-- Append-only de verdad: cualquier UPDATE o DELETE falla.
CREATE OR REPLACE FUNCTION raw.prevent_update_delete()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    RAISE EXCEPTION 'raw.pageviews_top es append-only: no se permite %', TG_OP;
END;
$$;

DROP TRIGGER IF EXISTS trg_pageviews_top_append_only ON raw.pageviews_top;
CREATE TRIGGER trg_pageviews_top_append_only
    BEFORE UPDATE OR DELETE ON raw.pageviews_top
    FOR EACH ROW EXECUTE FUNCTION raw.prevent_update_delete();

GRANT ALL PRIVILEGES ON SCHEMA raw TO airflow;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA raw TO airflow;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA raw TO airflow;
