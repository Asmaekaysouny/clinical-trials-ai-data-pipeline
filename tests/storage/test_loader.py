import json
from datetime import date

import psycopg
import pytest

from src.storage.loader import (
    build_dlq_message,
    get_conninfo,
    study_to_row,
    upsert_study,
)


def valid_study(**changes):
    study = {
        "nct_id": "NCT07959458",
        "title": "AI Clinical Trial",
        "overall_status": "RECRUITING",
        "study_type": "OBSERVATIONAL",
        "phases": ["PHASE2"],
        "conditions": ["Cancer"],
        "countries": ["France"],
        "lead_sponsor_name": "Test Sponsor",
        "lead_sponsor_class": "OTHER",
        "enrollment_count": 100,
        "start_date": "2026-11-01",
        "first_post_date": "2026-11-20",
        "last_update_date": "2026-11-25",
        "has_results": False,
    }
    study.update(changes)
    return study


# --- Tests sans base de données ---------------------------------------------


def test_study_to_row_converts_dates():
    row = study_to_row(valid_study(start_date="2026-11"))

    assert row["start_date"] == date(2026, 11, 1)
    assert row["last_update_date"] == date(2026, 11, 25)


def test_study_to_row_fills_missing_optional_fields():
    study = valid_study()
    for field in ("phases", "countries", "enrollment_count", "first_post_date"):
        del study[field]

    row = study_to_row(study)

    assert row["phases"] == []
    assert row["countries"] == []
    assert row["enrollment_count"] is None
    assert row["first_post_date"] is None


def test_study_to_row_requires_nct_id():
    with pytest.raises(ValueError):
        study_to_row(valid_study(nct_id=None))


def test_study_to_row_converts_extracted_at():
    row = study_to_row(valid_study(correlation_id="run-123", extracted_at="2026-12-18T14:36:57Z"))

    assert row["correlation_id"] == "run-123"
    assert row["extracted_at"].isoformat() == "2026-12-18T14:36:57+00:00"


def test_dlq_message_reuses_correlation_id():
    raw = json.dumps(valid_study(correlation_id="run-123")).encode("utf-8")

    correlation_id, value = build_dlq_message(raw, ValueError("boom"))

    assert correlation_id == "run-123"
    assert json.loads(value)["correlation_id"] == "run-123"


def test_dlq_message_keeps_original_message():
    _, value = build_dlq_message(b"{bad json", ValueError("boom"))

    result = json.loads(value)

    assert result["original_message"] == "{bad json"
    assert result["error_type"] == "LoadError.ValueError"


# --- Tests avec PostgreSQL (ignorés si la base n'est pas démarrée) ----------


@pytest.fixture
def connection():
    try:
        conn = psycopg.connect(get_conninfo(), connect_timeout=3)
    except psycopg.OperationalError:
        pytest.skip("PostgreSQL non disponible (docker compose up -d postgres)")

    # Table temporaire du même format : elle masque la vraie table
    # "studies" pendant le test et disparaît à la fermeture.
    conn.execute("CREATE TEMP TABLE studies (LIKE public.studies INCLUDING ALL)")
    conn.commit()

    yield conn

    conn.close()


def fetch(conn, nct_id):
    return conn.execute(
        "SELECT title, last_update_date, countries FROM studies WHERE nct_id = %s",
        (nct_id,),
    ).fetchone()


def count(conn):
    return conn.execute("SELECT count(*) FROM studies").fetchone()[0]


def test_upsert_inserts_new_study(connection):
    assert upsert_study(connection, valid_study()) is True

    assert fetch(connection, "NCT07959458") == (
        "AI Clinical Trial",
        date(2026, 11, 25),
        ["France"],
    )


def test_upsert_stores_traceability(connection):
    upsert_study(
        connection,
        valid_study(correlation_id="run-123", extracted_at="2026-12-18T14:36:57+00:00"),
    )

    correlation_id, extracted_at = connection.execute(
        "SELECT correlation_id, extracted_at FROM studies"
    ).fetchone()

    assert correlation_id == "run-123"
    assert extracted_at.isoformat() == "2026-12-18T14:36:57+00:00"


def test_upsert_same_message_twice_creates_no_duplicate(connection):
    upsert_study(connection, valid_study())
    upsert_study(connection, valid_study())

    assert count(connection) == 1


def test_upsert_newer_version_updates_study(connection):
    upsert_study(connection, valid_study())
    upsert_study(connection, valid_study(title="Nouveau titre", last_update_date="2026-12-01"))

    assert fetch(connection, "NCT07959458")[:2] == ("Nouveau titre", date(2026, 12, 1))


def test_upsert_older_version_is_ignored(connection):
    upsert_study(connection, valid_study(title="Version récente", last_update_date="2026-12-01"))

    changed = upsert_study(connection, valid_study(title="Vieille version"))

    assert changed is False
    assert fetch(connection, "NCT07959458")[0] == "Version récente"


def test_upsert_missing_title_raises_integrity_error(connection):
    study = valid_study()
    del study["title"]

    with pytest.raises(psycopg.IntegrityError):
        upsert_study(connection, study)


class IdleConsumer:
    """Faux consommateur Kafka : aucun message disponible."""

    def __init__(self):
        self.closed = False

    def subscribe(self, topics):
        pass

    def poll(self, timeout):
        return None

    def close(self):
        self.closed = True


class DummyProducer:
    def flush(self, timeout=None):
        return 0


class DummyConnection:
    def close(self):
        pass


def test_run_loader_stops_when_idle(monkeypatch):
    import src.storage.loader as module

    consumer = IdleConsumer()
    monkeypatch.setattr(module, "create_consumer", lambda: consumer)
    monkeypatch.setattr(module, "create_producer", DummyProducer)
    monkeypatch.setattr(module.psycopg, "connect", lambda *args, **kwargs: DummyConnection())

    processed = module.run_loader(max_idle_seconds=0.5)

    assert processed == 0
    assert consumer.closed
