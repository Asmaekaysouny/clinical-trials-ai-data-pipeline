import json

from kafka.scripts.config import TOPIC_VALID, TOPIC_DLQ
from src.consumer.consumer import process_message


def valid_message():
    return {
        "nct_id": "NCT07959458",
        "title": "AI Clinical Trial",
        "overall_status": "RECRUITING",
        "study_type": "OBSERVATIONAL",
        "last_update_date": "2026-11-25",
        "phases": [],
        "conditions": [],
        "countries": ["France"],
        "has_results": False,
    }


def test_valid_message_goes_to_valid_topic():
    raw = json.dumps(valid_message()).encode("utf-8")

    topic, key, value = process_message(raw)

    result = json.loads(value.decode("utf-8"))

    assert topic == TOPIC_VALID
    assert key == "NCT07959458"
    assert result["nct_id"] == "NCT07959458"


def test_invalid_message_goes_to_dlq():
    study = valid_message()
    study["nct_id"] = "INVALID"

    raw = json.dumps(study).encode("utf-8")

    topic, key, value = process_message(raw)

    result = json.loads(value.decode("utf-8"))

    assert topic == TOPIC_DLQ
    assert result["error_type"] == "ValidationError"
    assert result["original_message"] is not None


def test_invalid_json_goes_to_dlq():
    raw = b"{invalid json"

    topic, key, value = process_message(raw)

    result = json.loads(value.decode("utf-8"))

    assert topic == TOPIC_DLQ
    assert result["error_type"] == "JSONDecodeError"


def test_empty_message_goes_to_dlq():
    topic, key, value = process_message(None)

    result = json.loads(value.decode("utf-8"))

    assert topic == TOPIC_DLQ
    assert result["error_type"] == "ValueError"


def test_dlq_error_field_is_the_missing_field():
    study = valid_message()
    del study["title"]

    raw = json.dumps(study).encode("utf-8")

    topic, key, value = process_message(raw)

    result = json.loads(value.decode("utf-8"))

    assert topic == TOPIC_DLQ
    assert result["error_field"] == "title"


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


def test_run_consumer_stops_when_idle(monkeypatch):
    import src.consumer.consumer as module

    consumer = IdleConsumer()
    monkeypatch.setattr(module, "create_consumer", lambda: consumer)
    monkeypatch.setattr(module, "create_producer", DummyProducer)

    processed = module.run_consumer(max_idle_seconds=0.5)

    assert processed == 0
    assert consumer.closed


def test_valid_message_keeps_correlation_id():
    study = valid_message()
    study["correlation_id"] = "run-123"

    topic, key, value = process_message(json.dumps(study).encode("utf-8"))

    assert topic == TOPIC_VALID
    assert json.loads(value)["correlation_id"] == "run-123"


def test_dlq_message_keeps_correlation_id():
    study = valid_message()
    study["correlation_id"] = "run-123"
    del study["title"]

    topic, key, value = process_message(json.dumps(study).encode("utf-8"))

    assert topic == TOPIC_DLQ
    assert json.loads(value)["correlation_id"] == "run-123"


def test_dlq_message_without_correlation_id_gets_a_new_one():
    topic, key, value = process_message(b"{invalid json")

    result = json.loads(value)

    assert topic == TOPIC_DLQ
    assert result["correlation_id"]
    assert key == result["correlation_id"]
