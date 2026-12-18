from src.validation.validator import validate_study


def valid_study():
    return {
        "nct_id": "NCT07959458",
        "title": "AI Clinical Trial",
        "overall_status": "RECRUITING",
        "study_type": "OBSERVATIONAL",
        "last_update_date": "2026-11-25",
           }


def test_valid_study():
    assert validate_study(valid_study()) == []


def test_missing_title():
    study = valid_study()
    del study["title"]

    errors = validate_study(study)

    assert any("title" in error for error in errors)


def test_invalid_nct_id():
    study = valid_study()
    study["nct_id"] = "INVALID123"

    errors = validate_study(study)

    assert any("nct_id" in error for error in errors)


def test_invalid_study_type():
    study = valid_study()
    study["study_type"] = "UNKNOWN_TYPE"

    errors = validate_study(study)

    assert any("study_type" in error for error in errors)


def test_missing_field_error_names_the_field():
    study = valid_study()
    del study["title"]

    errors = validate_study(study)

    assert errors[0].startswith("title: ")


def test_unexpected_field_error_names_the_field():
    study = valid_study()
    study["unknown_field"] = "x"

    errors = validate_study(study)

    assert errors[0].startswith("unknown_field: ")


def test_traceability_fields_are_accepted():
    study = valid_study()
    study["correlation_id"] = "run-123"
    study["extracted_at"] = "2026-12-18T14:36:57+00:00"
    study["source"] = "clinicaltrials.gov"

    assert validate_study(study) == []


def test_invalid_extracted_at_is_rejected():
    study = valid_study()
    study["extracted_at"] = "hier midi"

    errors = validate_study(study)

    assert errors[0].startswith("extracted_at: ")
