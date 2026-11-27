import os

# Adresse de Kafka :
# - depuis le Mac : localhost:9092 (valeur par défaut)
# - depuis un conteneur Docker (Airflow) : kafka:29092, via la variable d'environnement
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

TOPIC_RAW = "ct.studies.raw"
TOPIC_VALID = "ct.studies.valid"
TOPIC_DLQ = "ct.studies.dlq"

# Nombre de partitions par topic (un seul broker, donc réplication = 1)
TOPICS = {
    TOPIC_RAW: 3,
    TOPIC_VALID: 3,
    TOPIC_DLQ: 1,
}
REPLICATION_FACTOR = 1
