import logging

from confluent_kafka.admin import AdminClient, NewTopic

from kafka.scripts.config import BOOTSTRAP_SERVERS, REPLICATION_FACTOR, TOPICS

logger = logging.getLogger("create_topics")


def creer_topics():
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})

    existants = admin.list_topics(timeout=10).topics
    a_creer = [
        NewTopic(nom, num_partitions=partitions, replication_factor=REPLICATION_FACTOR)
        for nom, partitions in TOPICS.items()
        if nom not in existants
    ]

    if not a_creer:
        logger.info("Tous les topics existent déjà")
        return

    resultats = admin.create_topics(a_creer)
    for nom, futur in resultats.items():
        futur.result()  # lève une erreur si la création a échoué
        logger.info(f"Topic créé : {nom} ({TOPICS[nom]} partitions)")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(name)s | %(message)s")
    creer_topics()
