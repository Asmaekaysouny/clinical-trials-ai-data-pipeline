import json
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker


SCHEMA_PATH = (
    Path(__file__).resolve().parents[2]
    / "schemas"
    / "study.schema.json"
)


def load_validator() -> Draft202012Validator:
    """Charge le schéma JSON et prépare le validateur."""
    with SCHEMA_PATH.open("r", encoding="utf-8-sig") as file:
        schema = json.load(file)

    Draft202012Validator.check_schema(schema)

    return Draft202012Validator(
        schema,
        format_checker=FormatChecker(),
    )


def validate_study(study: dict) -> list[str]:
    """Retourne la liste des erreurs de validation d'un essai."""
    validator = load_validator()

    errors = sorted(
        validator.iter_errors(study),
        key=lambda error: list(error.absolute_path),
    )

    return [
        f"{'.'.join(str(part) for part in error.absolute_path) or 'message'}: "
        f"{error.message}"
        for error in errors
    ]
