r"""Diagnostic : l'API lit-elle bien les predictions du topic Kafka ?

Usage (venv actif, depuis la racine du projet, API arretee ou non) :
    python src\diag_api_ingest.py
"""
import json
import os
import sys
from pathlib import Path

os.environ["IG_DISABLE_KAFKA"] = "1"  # on importe l'API sans lancer ses threads
sys.path.insert(0, str(Path(__file__).resolve().parent))

import api_backend as api
from kafka import KafkaConsumer, TopicPartition

print("Broker :", api.KAFKA_BOOTSTRAP, "| topic :", api.PREDICTIONS_TOPIC)
consumer = KafkaConsumer(bootstrap_servers=[api.KAFKA_BOOTSTRAP], enable_auto_commit=False)
partitions = consumer.partitions_for_topic(api.PREDICTIONS_TOPIC)
print("Partitions :", partitions)
if not partitions:
    sys.exit("Le topic n'existe pas ou n'a pas de partition.")

tp = TopicPartition(api.PREDICTIONS_TOPIC, sorted(partitions)[0])
consumer.assign([tp])
consumer.seek_to_beginning(tp)
print("Offsets debut/fin :", consumer.beginning_offsets([tp])[tp], "/", consumer.end_offsets([tp])[tp])

records = consumer.poll(timeout_ms=8000, max_records=50)
messages = [m for batch in records.values() for m in batch]
print(len(messages), "message(s) lu(s)")
if not messages:
    sys.exit("Aucun message lu alors que le topic en contient ? Probleme de connexion Kafka.")

first = messages[0].value
print("Premier message brut :", first[:300])
data = json.loads(first)
print("score =", data.get("score"), "| window_start =", data.get("window_start"),
      "-> epoch", api.parse_epoch(data.get("window_start")))

processor = api.PredictionProcessor()
for message in messages:
    processor.ingest_bytes(message.value)
processor.flush()
print("Traites par l'API :", processor.metrics()["total_predictions"], "/", len(messages))
