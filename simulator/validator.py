"""Validateur : sol.raw -> sol (messages valides) ou sol.dlq (rejetés, avec la raison).

Commit après l'écriture (at least once) : un doublon est possible, une perte non.
"""
import json
import logging
import os
import signal
from datetime import datetime, timezone

from confluent_kafka import Consumer, Producer

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("validator")

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
RAW_TOPIC = os.environ.get("RAW_TOPIC", "sol.raw")
CLEAN_TOPIC = os.environ.get("CLEAN_TOPIC", "sol")
DLQ_TOPIC = os.environ.get("DLQ_TOPIC", "sol.dlq")

# Valeurs physiquement possibles pour chaque mesure
RANGES = {
    "lat": (-90, 90), "lon": (-180, 180),
    "soil_moisture": (0, 100),
    "N": (0, 300), "P": (0, 300), "K": (0, 350),
    "ph": (0, 14),
    "air_temperature": (-20, 60),
    "air_humidity": (0, 100),
    "rainfall_mm": (0, 500),
}
REQUIRED = ["event_id", "parcel_id", "ts", *RANGES]


def validate(raw):
    """Retourne None si le message est bon, sinon la raison du rejet."""
    try:
        event = json.loads(raw)
    except Exception:
        return "not_valid_json"
    if not isinstance(event, dict):
        return "not_a_json_object"
    for field in REQUIRED:
        if field not in event:
            return f"missing_field:{field}"
    for field, (lo, hi) in RANGES.items():
        v = event[field]
        if isinstance(v, bool) or not isinstance(v, (int, float)):
            return f"wrong_type:{field}"
        if not (lo <= v <= hi):          # NaN échoue aussi ce test
            return f"out_of_range:{field}={v}"
    try:
        datetime.fromisoformat(str(event["ts"]).replace("Z", "+00:00"))
    except ValueError:
        return "bad_timestamp"
    return None


running = True


def stop(*_):
    global running
    running = False


def main():
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": "validator",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,     # on commit nous-mêmes, après l'écriture
    })
    producer = Producer({"bootstrap.servers": BOOTSTRAP, "enable.idempotence": True, "acks": "all"})
    consumer.subscribe([RAW_TOPIC])
    stats = {"ok": 0, "dlq": 0}
    log.info("Validateur démarré : %s -> %s / %s", RAW_TOPIC, CLEAN_TOPIC, DLQ_TOPIC)

    while running:
        msgs = consumer.consume(num_messages=200, timeout=1.0)
        if not msgs:
            continue
        for m in msgs:
            if m.error():
                log.warning("Erreur Kafka : %s", m.error())
                continue
            reason = validate(m.value())
            if reason is None:
                producer.produce(CLEAN_TOPIC, key=m.key(), value=m.value())
                stats["ok"] += 1
            else:
                dlq = {
                    "error": reason,
                    "source": f"{m.topic()}:{m.partition()}:{m.offset()}",
                    "received_at": datetime.now(timezone.utc).isoformat(),
                    "payload": m.value().decode("utf-8", errors="replace"),
                }
                producer.produce(DLQ_TOPIC, key=m.key(), value=json.dumps(dlq).encode("utf-8"))
                stats["dlq"] += 1
        if producer.flush(10) == 0:
            consumer.commit(asynchronous=False)
        else:
            log.error("Écriture non confirmée : pas de commit, les messages seront relus")
        if (stats["ok"] + stats["dlq"]) % 200 < len(msgs):
            log.info("bons=%d  rejetés(DLQ)=%d", stats["ok"], stats["dlq"])

    consumer.close()
    log.info("Arrêt propre. bons=%d rejetés=%d", stats["ok"], stats["dlq"])


if __name__ == "__main__":
    main()
