"""Simulateur de capteurs : 6 parcelles -> topic Kafka sol.raw.

Graine fixe : un redémarrage renvoie exactement les mêmes messages.
Une petite part des messages est fausse exprès (BAD_RATE) pour tester la DLQ.

Hors docker : python simulator.py --bootstrap localhost:9092 --max-ticks 20
"""
import argparse
import csv
import json
import logging
import math
import os
import random
import time
import uuid
from datetime import datetime, timedelta, timezone

from confluent_kafka import Producer

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("simulator")

NAMESPACE = uuid.UUID("12345678-1234-5678-1234-567812345678")


def load_parcels(path):
    parcels = []
    with open(path, newline="", encoding="utf-8-sig") as f:
        for row in csv.DictReader(f):
            p = {
                "parcel_id": row["parcel_id"],
                "lat": float(row["lat"]),
                "lon": float(row["lon"]),
                "base_N": float(row["N"]),
                "base_P": float(row["P"]),
                "base_K": float(row["K"]),
                "base_ph": float(row["ph"]),
                "field_capacity": float(row["field_capacity"]),
                "wilting_point": float(row["wilting_point"]),
                "depletion": float(row["depletion_per_hour"]),
                "irrigation": row["irrigation"] == "1",
                "irr_threshold": float(row["irrigation_threshold"]),
                "irr_pulse": float(row["irrigation_pulse"]),
            }
            # état qui évolue dans le temps
            p["moisture"] = 0.85 * p["field_capacity"]
            p["N"], p["P"], p["K"] = p["base_N"], p["base_P"], p["base_K"]
            parcels.append(p)
    return parcels


def site_climate(sim_time, step_h):
    """Climat commun à toute l'exploitation : température, humidité de l'air, pluie."""
    h = sim_time.hour + sim_time.minute / 60.0
    phase = 2 * math.pi * (h - 8.0) / 24.0          # maximum vers 14 h
    air_temp = 22.0 + 8.0 * math.sin(phase)
    air_hum = 68.0 - 22.0 * math.sin(phase)

    # pluie environ 1 jour sur 3, épisode de 3 h (graine = date)
    day_rng = random.Random(sim_time.strftime("%Y-%m-%d"))
    rain = 0.0
    if day_rng.random() < 0.33:
        start_h = day_rng.uniform(6, 18)
        total_mm = day_rng.uniform(5, 25)
        if start_h <= h < start_h + 3.0:
            rain = total_mm * step_h / 3.0
            air_hum += 20.0
    return air_temp, air_hum, rain


def step_parcel(p, rng, air_temp, rain, step_h):
    """Fait avancer l'état d'une parcelle d'un pas de temps."""
    et = max(0.2, (air_temp - 10.0) / 12.0)           # plus il fait chaud, plus le sol sèche
    p["moisture"] -= p["depletion"] * et * step_h
    p["moisture"] += 0.40 * rain                       # 1 mm de pluie ~ +0,4 % d'humidité du sol
    if p["irrigation"] and p["moisture"] < p["irr_threshold"]:
        p["moisture"] += p["irr_pulse"]                # arrosage automatique
    p["moisture"] = max(0.8 * p["wilting_point"], min(1.05 * p["field_capacity"], p["moisture"]))
    # N, P, K : marche aléatoire qui revient vers la valeur de base
    for k in ("N", "P", "K"):
        base = p["base_" + k]
        p[k] += 0.05 * (base - p[k]) + rng.gauss(0, 0.01 * max(base, 10))
        p[k] = max(0.0, p[k])


def make_event(p, ts_iso, air_temp, air_hum, rain, rng):
    return {
        "event_id": str(uuid.uuid5(NAMESPACE, f"{p['parcel_id']}|{ts_iso}")),
        "parcel_id": p["parcel_id"],
        "ts": ts_iso,
        "lat": p["lat"],
        "lon": p["lon"],
        "soil_moisture": round(p["moisture"] + rng.gauss(0, 0.05), 2),
        "N": round(p["N"], 1),
        "P": round(p["P"], 1),
        "K": round(p["K"], 1),
        "ph": round(p["base_ph"] + rng.gauss(0, 0.03), 2),
        "air_temperature": round(air_temp + rng.gauss(0, 0.4), 2),
        "air_humidity": round(max(15.0, min(99.9, air_hum + rng.gauss(0, 2.0))), 2),
        "rainfall_mm": round(rain, 2),
    }


def corrupt(event, rng):
    """Fabrique un message volontairement faux. Retourne les octets à envoyer."""
    kind = rng.choice(["missing", "range", "type", "garbage"])
    if kind == "missing":
        event.pop("soil_moisture", None)
    elif kind == "range":
        event["soil_moisture"] = 140.0
    elif kind == "type":
        event["N"] = "abc"
    else:
        return b"{garbage not json"
    return json.dumps(event).encode("utf-8")


def parse_args():
    e = os.environ.get
    here = os.path.dirname(os.path.abspath(__file__))
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bootstrap", default=e("KAFKA_BOOTSTRAP", "localhost:9092"))
    ap.add_argument("--topic", default=e("TOPIC", "sol.raw"))
    ap.add_argument("--parcels-file", default=e("PARCELS_FILE", os.path.join(here, "..", "data", "parcels_ref.csv")))
    ap.add_argument("--interval-seconds", type=float, default=float(e("INTERVAL_SECONDS", "2")))
    ap.add_argument("--sim-step-minutes", type=int, default=int(e("SIM_STEP_MINUTES", "30")))
    ap.add_argument("--sim-start", default=e("SIM_START", "2026-11-20T00:00:00Z"))
    ap.add_argument("--bad-rate", type=float, default=float(e("BAD_RATE", "0.02")))
    ap.add_argument("--max-ticks", type=int, default=int(e("MAX_TICKS", "0")), help="0 = infini")
    ap.add_argument("--seed", type=int, default=int(e("SEED", "42")))
    return ap.parse_args()


def main():
    a = parse_args()
    rng = random.Random(a.seed)
    parcels = load_parcels(a.parcels_file)
    sim_time = datetime.fromisoformat(a.sim_start.replace("Z", "+00:00")).astimezone(timezone.utc)
    step_h = a.sim_step_minutes / 60.0

    producer = Producer({
        "bootstrap.servers": a.bootstrap,
        "client.id": "isse12-simulator",
        "enable.idempotence": True,   # pas de doublon si Kafka réessaie un envoi
        "acks": "all",
    })
    stats = {"sent": 0, "bad": 0, "failed": 0}

    def on_delivery(err, msg):
        if err is not None:
            stats["failed"] += 1
            log.error("Livraison échouée : %s", err)

    log.info("Démarrage : %d parcelles -> %s (%s), BAD_RATE=%s", len(parcels), a.topic, a.bootstrap, a.bad_rate)
    tick = 0
    try:
        while a.max_ticks == 0 or tick < a.max_ticks:
            ts_iso = sim_time.strftime("%Y-%m-%dT%H:%M:%SZ")
            air_temp, air_hum, rain = site_climate(sim_time, step_h)
            for p in parcels:
                step_parcel(p, rng, air_temp, rain, step_h)
                event = make_event(p, ts_iso, air_temp, air_hum, rain, rng)
                if rng.random() < a.bad_rate:
                    payload = corrupt(event, rng)
                    stats["bad"] += 1
                else:
                    payload = json.dumps(event).encode("utf-8")
                # key = parcel_id : même partition, ordre conservé
                producer.produce(a.topic, key=p["parcel_id"].encode(), value=payload, on_delivery=on_delivery)
                stats["sent"] += 1
            producer.poll(0)
            tick += 1
            sim_time += timedelta(minutes=a.sim_step_minutes)
            if tick % 24 == 0:
                log.info("tick %d | temps simulé %s | envoyés=%d dont faux=%d | échecs=%d",
                         tick, ts_iso, stats["sent"], stats["bad"], stats["failed"])
            time.sleep(a.interval_seconds)
    except KeyboardInterrupt:
        log.info("Arrêt demandé")
    finally:
        left = producer.flush(15)
        log.info("Terminé : envoyés=%d (dont faux=%d), échecs=%d, non confirmés=%d",
                 stats["sent"], stats["bad"], stats["failed"], left)


if __name__ == "__main__":
    main()
