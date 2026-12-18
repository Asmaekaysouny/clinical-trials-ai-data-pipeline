-- Table des essais cliniques IA : une ligne par essai (clé nct_id).
-- Exécuté automatiquement par Postgres au premier démarrage du conteneur
-- (dossier monté dans /docker-entrypoint-initdb.d).

CREATE TABLE IF NOT EXISTS studies (
    nct_id             VARCHAR(11) PRIMARY KEY,
    title              TEXT        NOT NULL,
    overall_status     TEXT        NOT NULL,
    study_type         TEXT        NOT NULL,
    phases             TEXT[]      NOT NULL DEFAULT '{}',
    conditions         TEXT[]      NOT NULL DEFAULT '{}',
    countries          TEXT[]      NOT NULL DEFAULT '{}',
    lead_sponsor_name  TEXT,
    lead_sponsor_class TEXT,
    enrollment_count   INTEGER CHECK (enrollment_count >= 0),
    start_date         DATE,
    first_post_date    DATE,
    last_update_date   DATE        NOT NULL,
    has_results        BOOLEAN,
    loaded_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);
