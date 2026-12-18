def normalize_study(study: dict) -> dict:
    """Nettoie et normalise les données d'un essai clinique."""
    normalized = study.copy()

    # Supprimer les espaces inutiles dans les chaînes de caractères
    for field, value in normalized.items():
        if isinstance(value, str):
            normalized[field] = value.strip()

    # Nettoyer et dédoublonner les listes de chaînes
    for field in ("phases", "conditions", "countries"):
        values = normalized.get(field)

        if isinstance(values, list):
            normalized[field] = list(
                dict.fromkeys(
                    value.strip()
                    for value in values
                    if isinstance(value, str) and value.strip()
                )
            )

    # Compléter les dates partielles : YYYY-MM devient YYYY-MM-01
    start_date = normalized.get("start_date")

    if isinstance(start_date, str) and len(start_date) == 7:
        normalized["start_date"] = f"{start_date}-01"

    return normalized