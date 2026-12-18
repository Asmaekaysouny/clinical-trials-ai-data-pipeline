from __future__ import annotations

import json
import logging
import time
from datetime import datetime, timezone

from confluent_kafka import Consumer, Producer

from kafka.scripts.config import (
    BOOTSTRAP_SERVERS,
    TOPIC_RAW,
    TOPIC_VALID,
    TOPIC_DLQ,
)
from src.common.correlation import correlation_id_from
from src.common.normalizer import normalize_study
from src.validation.validator import validate_study


logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def create_consumer():
    return Consumer({
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "group.id": "clinical-trials-validator",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })


def create_producer():
    return Producer({
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "enable.idempotence": True,
        "acks": "all",
    })


def process_message(raw_value):
    """Normalise, valide et prépare le message pour Kafka."""

    original_message = None
    study = None

    try:
        if raw_value is None:
            raise ValueError("Message Kafka sans contenu.")

        original_message = raw_value.decode("utf-8")
        study = json.loads(original_message)

        if not isinstance(study, dict):
            raise ValueError("Le message JSON doit être un objet.")

        study = normalize_study(study)
        errors = validate_study(study)

        if errors:
            error_type = "ValidationError"
            error_message = "; ".join(errors)
            error_field = errors[0].split(":")[0]

            raise ValueError(error_message)

        return (
            TOPIC_VALID,
            study["nct_id"],
            json.dumps(study, ensure_ascii=False).encode("utf-8"),
        )

    except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as error:

        if raw_value is not None and original_message is None:
            original_message = raw_value.decode("utf-8", errors="replace")

        error_type = locals().get("error_type", type(error).__name__)
        error_message = locals().get("error_message", str(error))
        error_field = locals().get("error_field")

        # Même identifiant que le reste du run (repli : un nouvel uuid)
        correlation_id = correlation_id_from(study)

        nct_id = study.get("nct_id") if isinstance(study, dict) else None
        key = nct_id if isinstance(nct_id, str) and nct_id else correlation_id

        dlq_message = {
            "original_message": original_message,
            "error_type": error_type,
            "error_message": error_message,
            "error_field": error_field,
            "failed_at": datetime.now(timezone.utc).isoformat(),
            "correlation_id": correlation_id,
        }

        return (
            TOPIC_DLQ,
            key,
            json.dumps(dlq_message, ensure_ascii=False).encode("utf-8"),
        )


def send_and_confirm(producer, topic, key, value):
    """Attend la confirmation de livraison par Kafka."""

    errors = []

    def delivery_callback(error, message):
        if error is not None:
            errors.append(str(error))

    producer.produce(
        topic,
        key=key,
        value=value,
        on_delivery=delivery_callback,
    )

    remaining = producer.flush(timeout=30)

    if remaining > 0:
        raise RuntimeError("Délai dépassé lors de l'envoi Kafka.")

    if errors:
        raise RuntimeError(errors[0])


def run_consumer(max_idle_seconds=None):
    """Valide les messages de ct.studies.raw et les route vers valid ou DLQ.

    Sans max_idle_seconds : tourne en continu (arrêt par Ctrl+C).
    Avec max_idle_seconds : s'arrête après ce délai sans nouveau message
    (utilisé par Airflow, où une tâche doit se terminer).
    Retourne le nombre de messages traités.
    """
    consumer = create_consumer()
    producer = create_producer()

    consumer.subscribe([TOPIC_RAW])

    logger.info("Consommateur démarré sur %s", TOPIC_RAW)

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

            topic, key, value = process_message(message.value())

            send_and_confirm(producer, topic, key, value)

            consumer.commit(
                message=message,
                asynchronous=False,
            )

            logger.info(
                "[%s] %s → %s",
                json.loads(value).get("correlation_id"),
                key,
                topic,
            )
            processed += 1

    except KeyboardInterrupt:
        logger.info("Arrêt demandé.")

    finally:
        consumer.close()
        producer.flush()

    logger.info("%s messages traités.", processed)
    return processed


if __name__ == "__main__":
    run_consumer()