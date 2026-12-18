import json
import logging
import time
from datetime import date, timedelta
from pathlib import Path

import requests

logger = logging.getLogger("connecteur")

URL = "https://clinicaltrials.gov/api/v2/studies"

NB_TENTATIVES_MAX = 5
CODES_A_REESSAYER = {429, 500, 502, 503, 504}

FICHIER_WATERMARK = Path(__file__).resolve().parent.parent / "data" / "watermark.json"
MARGE_JOURS = 1
MOTS_CLES = '"artificial intelligence" OR "machine learning" OR "deep learning"'
TAILLE_PAGE = 1000


def transformer_essai(essai):
    protocole = essai.get("protocolSection", {})

    identification = protocole.get("identificationModule", {})
    statut = protocole.get("statusModule", {})
    design = protocole.get("designModule", {})
    conditions = protocole.get("conditionsModule", {})
    promoteur = protocole.get("sponsorCollaboratorsModule", {}).get("leadSponsor", {})
    lieux = protocole.get("contactsLocationsModule", {}).get("locations", [])

    pays = sorted({lieu.get("country") for lieu in lieux if lieu.get("country")})

    return {
        "nct_id": identification.get("nctId"),
        "title": identification.get("briefTitle"),
        "overall_status": statut.get("overallStatus"),
        "study_type": design.get("studyType"),
        "phases": design.get("phases", []),
        "conditions": conditions.get("conditions", []),
        "lead_sponsor_name": promoteur.get("name"),
        "lead_sponsor_class": promoteur.get("class"),
        "countries": pays,
        "enrollment_count": design.get("enrollmentInfo", {}).get("count"),
        "start_date": statut.get("startDateStruct", {}).get("date"),
        "first_post_date": statut.get("studyFirstPostDateStruct", {}).get("date"),
        "last_update_date": statut.get("lastUpdatePostDateStruct", {}).get("date"),
        "has_results": essai.get("hasResults", False),
    }

def appeler_api(params):
    for tentative in range(1, NB_TENTATIVES_MAX + 1):
        try:
            response = requests.get(URL, params=params, timeout=30)
        except (requests.Timeout, requests.ConnectionError) as erreur:
            logger.warning(f"Tentative {tentative} : problème réseau ({erreur.__class__.__name__})")
        else:
            if response.status_code == 200:
                return response.json()
            if response.status_code not in CODES_A_REESSAYER:
                response.raise_for_status()
            logger.warning(f"Tentative {tentative} : erreur HTTP {response.status_code}")

        if tentative < NB_TENTATIVES_MAX:
            pause = 2 ** tentative
            logger.warning(f"Nouvel essai dans {pause} s...")
            time.sleep(pause)

    logger.error(f"Abandon après {NB_TENTATIVES_MAX} tentatives")
    raise RuntimeError(f"Échec après {NB_TENTATIVES_MAX} tentatives")


def lire_watermark():
    if not FICHIER_WATERMARK.exists():
        return None
    contenu = json.loads(FICHIER_WATERMARK.read_text())
    return contenu["last_update_date"]


def ecrire_watermark(date_maj):
    FICHIER_WATERMARK.parent.mkdir(parents=True, exist_ok=True)
    FICHIER_WATERMARK.write_text(json.dumps({"last_update_date": date_maj}))


def extraire_essais(watermark, mots_cles=MOTS_CLES):
    params = {
        "query.term": mots_cles,
        "pageSize" : TAILLE_PAGE, 
    }

    if watermark is None:
        logger.info("Aucun watermark : chargement complet (backfill)")
    else:
        debut = date.fromisoformat(watermark) - timedelta(days=MARGE_JOURS)
        params["filter.advanced"] = f"AREA[LastUpdatePostDate]RANGE[{debut},MAX]"
        logger.info(f"Watermark trouvé ({watermark}) : essais mis à jour depuis le {debut}")

    tous_les_essais = []
    numero_page = 0

    while True:
        numero_page += 1
        donnees = appeler_api(params)

        essais = donnees["studies"]
        tous_les_essais.extend(essais)
        logger.info(f"Page {numero_page} : {len(essais)} essais (total : {len(tous_les_essais)})")

        token = donnees.get("nextPageToken")
        if token is None:
            break

        params["pageToken"] = token
        time.sleep(1)

    logger.info(f"Terminé : {len(tous_les_essais)} essais récupérés en {numero_page} pages")
    return [transformer_essai(essai) for essai in tous_les_essais]


def calculer_watermark(messages):
    dates = [m["last_update_date"] for m in messages if m["last_update_date"]]
    if not dates:
        return None
    return max(dates)


if __name__ == "__main__":
    # Lancé seul, le connecteur sert de test : il affiche les essais
    # mais n'écrit pas le watermark (c'est le producer qui le fait,
    # une fois les messages bien envoyés dans Kafka).
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(name)s | %(message)s")
    messages = extraire_essais(lire_watermark())
    print(f"Watermark calculé (non enregistré) : {calculer_watermark(messages)}")
    if messages:
        print("Exemple de message :")
        print(messages[0])