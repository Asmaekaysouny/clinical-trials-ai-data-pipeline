import json
import logging
from collections import Counter

from confluent_kafka import Producer

from connectors.clinicaltrials import (
    calculer_watermark,
    ecrire_watermark,
    extraire_essais,
    lire_watermark,
)
from kafka.scripts.config import BOOTSTRAP_SERVERS, TOPIC_RAW
from kafka.scripts.create_topics import creer_topics

logger = logging.getLogger("producer")


def creer_producer():
    return Producer({
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "enable.idempotence": True,  # pas de doublon si le producer renvoie un message
        "acks": "all",               # Kafka confirme seulement quand le message est bien écrit
    })


def envoyer_messages(messages):
    producer = creer_producer()
    partitions = Counter()
    erreurs = []

    def rapport_livraison(erreur, message):
        if erreur is not None:
            erreurs.append(str(erreur))
        else:
            partitions[message.partition()] += 1

    for message in messages:
        producer.produce(
            TOPIC_RAW,
            key=message["nct_id"],
            value=json.dumps(message, ensure_ascii=False).encode("utf-8"),
            on_delivery=rapport_livraison,
        )
        producer.poll(0)  # traite les rapports de livraison au fil de l'eau

    producer.flush()  # attend que tous les messages soient confirmés par Kafka

    if erreurs:
        raise RuntimeError(f"{len(erreurs)} messages non livrés, ex. : {erreurs[0]}")

    logger.info(f"{sum(partitions.values())} messages envoyés dans {TOPIC_RAW}")
    for partition in sorted(partitions):
        logger.info(f"  partition {partition} : {partitions[partition]} messages")


def main():
    creer_topics()

    messages = extraire_essais(lire_watermark())
    if not messages:
        logger.info("Aucun nouvel essai : rien à envoyer, watermark inchangé")
        return

    envoyer_messages(messages)

    # Le watermark n'avance qu'une fois tous les messages confirmés par Kafka
    nouveau_watermark = calculer_watermark(messages)
    if nouveau_watermark:
        ecrire_watermark(nouveau_watermark)
        logger.info(f"Nouveau watermark enregistré : {nouveau_watermark}")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(name)s | %(message)s")
    main()