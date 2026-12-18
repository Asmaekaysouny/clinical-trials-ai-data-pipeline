"""Chargeur : lit ct.studies.valid et enregistre les essais dans PostgreSQL.

Une ligne par essai (clé nct_id). Un essai déjà présent n'est mis à jour
que si le message est au moins aussi récent (last_update_date).
L'offset Kafka n'est commité qu'après le commit en base : en cas de panne,
le message est relu, et l'upsert évite les doublons.
"""

from __future__ import annotations

import json
import logging
import os
import time
from datetime import date, datetime, timezone

import psycopg
from confluent_kafka import Consumer, Producer

from kafka.scripts.config import BOOTSTRAP_SERVERS, TOPIC_DLQ, TOPIC_VALID
from src.common.correlation import correlation_id_from_bytes


logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


COLUMNS = (
    "nct_id",
    "title",
    "overall_status",
    "study_type",
    "phases",
    "conditions",
    "countries",
    "lead_sponsor_name",
    "lead_sponsor_class",
    "enrollment_count",
    "start_date",
    "first_post_date",
    "last_update_date",
    "has_results",
    # Traçabilité : exécution du DAG et date d'extraction d'où vient la ligne
    "correlation_id",
    "extracted_at",
)

DATE_COLUMNS = ("start_date", "first_post_date", "last_update_date")
TIMESTAMP_COLUMNS = ("extracted_at",)
LIST_COLUMNS = ("phases", "conditions", "countries")

UPSERT_SQL = f"""
INSERT INTO studies ({", ".join(COLUMNS)})
VALUES ({", ".join(f"%({column})s" for column in COLUMNS)})
ON CONFLICT (nct_id) DO UPDATE SET
    {", ".join(f"{column} = EXCLUDED.{column}" for column in COLUMNS[1:])},
    loaded_at = now()
WHERE studies.last_update_date <= EXCLUDED.last_update_date
"""


def get_conninfo() -> str:
    """Paramètres de connexion PostgreSQL.

    Par défaut : le Postgres du docker-compose vu depuis le PC (localhost:5434).
    Depuis un conteneur (Airflow) : POSTGRES_HOST=postgres et POSTGRES_PORT=5432.
    """
    return psycopg.conninfo.make_conninfo(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5434"),
        dbname=os.getenv("POSTGRES_DB", "clinical_trials"),
        user=os.getenv("POSTGRES_USER", "clinical"),
        password=os.getenv("POSTGRES_PASSWORD", "clinical"),
    )


def to_date(value):
    """Convertit 'YYYY-MM-DD' (ou 'YYYY-MM') en date ; None reste None."""
    if value is None:
        return None
    if len(value) == 7:
        value = f"{value}-01"
    return date.fromisoformat(value)


def to_timestamp(value):
    """Convertit une date-heure ISO 8601 en datetime ; None reste None."""
    if value is None:
        return None
    # "Z" n'est accepté par fromisoformat qu'à partir de Python 3.11
    if value.endswith("Z"):
        value = f"{value[:-1]}+00:00"
    return datetime.fromisoformat(value)


def study_to_row(study: dict) -> dict:
    """Prépare les paramètres SQL d'un essai validé."""
    row = {column: study.get(column) for column in COLUMNS}

    for column in LIST_COLUMNS:
        row[column] = row[column] or []

    for column in DATE_COLUMNS:
        row[column] = to_date(row[column])

    for column in TIMESTAMP_COLUMNS:
        row[column] = to_timestamp(row[column])

    if not row["nct_id"]:
        raise ValueError("Essai sans nct_id.")

    return row


def upsert_study(connection, study: dict) -> bool:
    """Insère ou met à jour un essai. Retourne True si la table a changé."""
    with connection.cursor() as cursor:
        cursor.execute(UPSERT_SQL, study_to_row(study))
        changed = cursor.rowcount == 1

    connection.commit()
    return changed


def build_dlq_message(raw_value, error) -> tuple[str, bytes]:
    """Message DLQ au même format que celui du validateur."""
    original_message = (
        raw_value.decode("utf-8", errors="replace") if raw_value is not None else None
    )
    # Même identifiant que le reste du run (repli : un nouvel uuid)
    correlation_id = correlation_id_from_bytes(raw_value)

    dlq_message = {
        "original_message": original_message,
        "error_type": f"LoadError.{type(error).__name__}",
        "error_message": str(error),
        "error_field": None,
        "failed_at": datetime.now(timezone.utc).isoformat(),
        "correlation_id": correlation_id,
    }

    return correlation_id, json.dumps(dlq_message, ensure_ascii=False).encode("utf-8")


def create_consumer():
    return Consumer({
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "group.id": "clinical-trials-loader",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })


def create_producer():
    return Producer({
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "enable.idempotence": True,
        "acks": "all",
    })


def send_to_dlq(producer, key, value):
    errors = []

    def on_delivery(error, message):
        if error is not None:
            errors.append(error)

    producer.produce(TOPIC_DLQ, key=key, value=value, on_delivery=on_delivery)
    remaining = producer.flush(timeout=30)

    if remaining or errors:
        raise RuntimeError(f"Envoi DLQ impossible : {errors[0] if errors else 'timeout'}")


def handle_message(connection, producer, message):
    """Charge un message ; un message inexploitable part en DLQ.

    Une panne de connexion (psycopg.OperationalError) n'est pas interceptée :
    le chargeur s'arrête sans commiter l'offset, le message sera relu.
    """
    raw_value = message.value()

    try:
        study = json.loads(raw_value.decode("utf-8"))
        if not isinstance(study, dict):
            raise ValueError("Le message JSON doit être un objet.")

        changed = upsert_study(connection, study)
        logger.info(
            "[%s] Essai %s %s",
            study.get("correlation_id"),
            study["nct_id"],
            "enregistré" if changed else "ignoré (version plus ancienne)",
        )

    except (
        AttributeError,
        UnicodeDecodeError,
        ValueError,
        TypeError,
        psycopg.DataError,
        psycopg.IntegrityError,
    ) as error:
        connection.rollback()
        correlation_id, dlq_value = build_dlq_message(raw_value, error)
        key = message.key().decode("utf-8") if message.key() else correlation_id
        send_to_dlq(producer, key, dlq_value)
        logger.error("[%s] %s → %s : %s", correlation_id, key, TOPIC_DLQ, error)


def run_loader(max_idle_seconds=None):
    """Charge les messages de ct.studies.valid dans PostgreSQL.

    Sans max_idle_seconds : tourne en continu (arrêt par Ctrl+C).
    Avec max_idle_seconds : s'arrête après ce délai sans nouveau message
    (utilisé par Airflow, où une tâche doit se terminer).
    Retourne le nombre de messages traités.
    """
    consumer = create_consumer()
    producer = create_producer()
    connection = psycopg.connect(get_conninfo())

    consumer.subscribe([TOPIC_VALID])
    logger.info("Chargeur démarré sur %s", TOPIC_VALID)

    processed = 0
    last_message_at = time.monotonic()

    try:
        while True:
            message = consumer.poll(1.0)

            if message is None:
                if max_idle_seconds and time.monotonic() - last_message_at > max_idle_seconds:
                    logger.info("Plus de message depuis %s s, arrêt.", max_idle_seconds)
                    break
                continue

            last_message_at = time.monotonic()

            if message.error():
                logger.error("Erreur Kafka : %s", message.error())
                continue

            handle_message(connection, producer, message)
            consumer.commit(message=message, asynchronous=False)
            processed += 1

    except KeyboardInterrupt:
        logger.info("Arrêt demandé.")

    finally:
        consumer.close()
        producer.flush()
        connection.close()

    logger.info("%s messages traités.", processed)
    return processed


if __name__ == "__main__":
    run_loader()
