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
