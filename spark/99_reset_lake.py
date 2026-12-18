"""Vide le lac (bronze, silver, gold, checkpoints). Kafka n'est pas touché.

    docker compose exec jupyter python /opt/spark-jobs/99_reset_lake.py --oui-vraiment
"""
import argparse

from common import BUCKET, s3_client

PREFIXES = ["bronze/", "silver/", "gold/", "gold_export/", "spike/", "_checkpoints/"]

ap = argparse.ArgumentParser()
ap.add_argument("--oui-vraiment", action="store_true", dest="confirme",
                help="obligatoire : confirme la suppression")
args = ap.parse_args()

s3 = s3_client()
total = 0
for prefix in PREFIXES:
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix):
        objets = [{"Key": o["Key"]} for o in page.get("Contents", [])]
        if not objets:
            continue
        total += len(objets)
        if args.confirme:
            s3.delete_objects(Bucket=BUCKET, Delete={"Objects": objets})

if args.confirme:
    print(f"{total} objets supprimés du bucket {BUCKET}. Le lac est vide.")
    print("Relancez ensuite : 01_kafka_to_bronze.py puis 02_bronze_to_silver.py")
else:
    print(f"{total} objets SERAIENT supprimés du bucket {BUCKET} (préfixes : {', '.join(PREFIXES)}).")
    print("Rien n'a été supprimé. Ajoutez --oui-vraiment pour le faire.")
