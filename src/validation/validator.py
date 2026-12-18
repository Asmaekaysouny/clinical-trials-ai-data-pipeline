from __future__ import annotations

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


def error_field(error) -> str:
    """Retourne le nom du champ concerné par une erreur de validation."""
    path = ".".join(str(part) for part in error.absolute_path)

    if path:
        return path

    # Champ obligatoire absent : l'erreur porte sur l'objet entier,
    # le nom du champ se trouve dans le message ("'title' is a required property").
    if error.validator == "required":
        for name in error.validator_value:
            if error.message.startswith(repr(name)):
                return name

    # Champ non prévu par le schéma (additionalProperties: false).
    if error.validator == "additionalProperties" and isinstance(error.instance, dict):
        allowed = error.schema.get("properties", {})
        extra = sorted(name for name in error.instance if name not in allowed)
        if extra:
            return ",".join(extra)

    return "message"


def validate_study(study: dict) -> list[str]:
    """Retourne la liste des erreurs de validation d'un essai."""
    validator = load_validator()

    errors = sorted(
        validator.iter_errors(study),
        key=lambda error: list(error.absolute_path),
    )

    return [f"{error_field(error)}: {error.message}" for error in errors]
