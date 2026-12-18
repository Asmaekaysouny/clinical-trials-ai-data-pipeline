from src.common.normalizer import normalize_study


def test_trim_strings():
    study = {
        "nct_id": " NCT07959458 ",
        "title": " AI Clinical Trial ",
    }

    result = normalize_study(study)

    assert result["nct_id"] == "NCT07959458"
    assert result["title"] == "AI Clinical Trial"


def test_remove_duplicates():
    study = {
        "countries": ["France", "France", "Germany"],
        "conditions": ["Cancer", " Cancer ", "Diabetes"],
    }

    result = normalize_study(study)

    assert result["countries"] == ["France", "Germany"]
    assert result["conditions"] == ["Cancer", "Diabetes"]


def test_normalize_partial_start_date():
    study = {"start_date": "2026-11"}

    result = normalize_study(study)

    assert result["start_date"] == "2026-11-01"


def test_preserve_none_values():
    study = {
        "lead_sponsor_name": None,
        "enrollment_count": None,
    }

    result = normalize_study(study)

    assert result["lead_sponsor_name"] is None
    assert result["enrollment_count"] is None