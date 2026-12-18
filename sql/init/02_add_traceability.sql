-- Traçabilité : de quelle exécution du DAG vient chaque ligne.
-- Exécuté automatiquement sur une base neuve (après 01_create_studies.sql).
-- Sur une base existante, à lancer une fois :
--   docker exec -i postgres psql -U clinical -d clinical_trials < sql/init/02_add_traceability.sql

ALTER TABLE studies ADD COLUMN IF NOT EXISTS correlation_id TEXT;
ALTER TABLE studies ADD COLUMN IF NOT EXISTS extracted_at   TIMESTAMPTZ;

CREATE INDEX IF NOT EXISTS studies_correlation_id_idx ON studies (correlation_id);
