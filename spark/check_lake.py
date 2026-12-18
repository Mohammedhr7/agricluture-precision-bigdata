"""Affiche le contenu du lac : fichiers MinIO, versions delta, lignes et historique.

    docker compose exec jupyter python /opt/spark-jobs/check_lake.py
"""
from delta.tables import DeltaTable

from common import (BRONZE_PATH, GOLD_DAILY_PATH, QUARANTINE_PATH, SILVER_PATH,
                    BUCKET, ensure_bucket, get_spark, s3_client)

ensure_bucket()
s3 = s3_client()

# 1. les fichiers de MinIO
print("=== Contenu du bucket", BUCKET, "===")
for layer in ["bronze", "silver", "gold", "gold_export", "_checkpoints"]:
    objs = s3.list_objects_v2(Bucket=BUCKET, Prefix=f"{layer}/").get("Contents", [])
    size_kb = sum(o["Size"] for o in objs) / 1024
    print(f"  {layer:14s}: {len(objs):5d} fichiers, {size_kb:10.1f} Ko")

# 2. le journal de transactions
print("\n=== Journal de transactions (_delta_log) ===")
for name, path in [("bronze/sol", BRONZE_PATH), ("silver/sol_silver", SILVER_PATH),
                   ("silver/quarantaine", QUARANTINE_PATH), ("gold/parcelle_daily", GOLD_DAILY_PATH)]:
    prefix = path.replace(f"s3a://{BUCKET}/", "") + "/_delta_log/"
    fichiers = [o["Key"].split("/")[-1]
                for o in s3.list_objects_v2(Bucket=BUCKET, Prefix=prefix).get("Contents", [])
                if o["Key"].endswith(".json")]
    if fichiers:
        print(f"  {name:22s}: {len(fichiers)} version(s) -> {', '.join(sorted(fichiers)[-3:])}")
    else:
        print(f"  {name:22s}: table absente")

# 3. lignes et historique
spark = get_spark("check_lake")
spark.sparkContext.setLogLevel("WARN")

print("\n=== Lignes et dernières opérations ===")
for name, path in [("bronze/sol", BRONZE_PATH), ("silver/sol_silver", SILVER_PATH),
                   ("silver/quarantaine", QUARANTINE_PATH), ("gold/parcelle_daily", GOLD_DAILY_PATH)]:
    if not DeltaTable.isDeltaTable(spark, path):
        print(f"\n  {name} : table absente")
        continue
    n = spark.read.format("delta").load(path).count()
    print(f"\n  {name} : {n} lignes")
    (spark.sql(f"DESCRIBE HISTORY delta.`{path}` LIMIT 3")
          .select("version", "timestamp", "operation").show(truncate=False))

if DeltaTable.isDeltaTable(spark, QUARANTINE_PATH):
    print("  Motifs de rejet en quarantaine :")
    (spark.read.format("delta").load(QUARANTINE_PATH)
          .groupBy("motif").count().orderBy("count", ascending=False).show(truncate=False))

spark.stop()
