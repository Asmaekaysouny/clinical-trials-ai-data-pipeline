import json

from confluent_kafka import Producer
from kafka.scripts.config import BOOTSTRAP_SERVERS, TOPIC_RAW


study = {
    "nct_id": "NCT07959458",
    "title": "AI Clinical Trial - Integration Test",
    "overall_status": "RECRUITING",
    "study_type": "OBSERVATIONAL",
    "phases": [],
    "conditions": ["Artificial Intelligence"],
    "lead_sponsor_name": "Test Sponsor",
    "lead_sponsor_class": "OTHER",
    "countries": ["France"],
    "enrollment_count": 100,
    "start_date": "2026-11",
    "first_post_date": "2026-11-20",
    "last_update_date": "2026-11-25",
    "has_results": False,
}

producer = Producer({
    "bootstrap.servers": BOOTSTRAP_SERVERS,
})

producer.produce(
    TOPIC_RAW,
    key=study["nct_id"],
    value=json.dumps(study).encode("utf-8"),
)

remaining = producer.flush(timeout=30)

if remaining:
    raise RuntimeError("Le message n'a pas été envoyé.")

print("Message de test envoyé dans", TOPIC_RAW)