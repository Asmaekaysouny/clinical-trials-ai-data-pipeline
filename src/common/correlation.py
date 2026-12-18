from __future__ import annotations

import json
import uuid


def correlation_id_from(study) -> str:
    """Reprend le correlation_id du message (un par exécution du DAG).

    Un nouvel identifiant est créé en secours si le message n'en a pas
    ou si son JSON est illisible.
    """
    value = study.get("correlation_id") if isinstance(study, dict) else None

    if isinstance(value, str) and value.strip():
        return value.strip()

    return str(uuid.uuid4())


def correlation_id_from_bytes(raw_value) -> str:
    """Même chose à partir du message Kafka brut (bytes)."""
    try:
        study = json.loads(raw_value.decode("utf-8"))
    except (AttributeError, UnicodeDecodeError, ValueError):
        study = None

    return correlation_id_from(study)
