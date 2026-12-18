"""Petit test de Delta Lake sur MinIO : write, MERGE, historique, time travel, RESTORE.

    docker compose exec jupyter python /opt/spark-jobs/00_delta_spike.py
"""
from delta.tables import DeltaTable
from pyspark.sql import functions as F

from common import BUCKET, ensure_bucket, get_spark

spark = get_spark("delta_spike")
spark.sparkContext.setLogLevel("WARN")
ensure_bucket()

path = f"s3a://{BUCKET}/spike/delta_test"
cols = ["parcel_id", "ts", "soil_moisture", "version"]

# 1. premier write
df1 = spark.createDataFrame(
    [("PARCEL-01", "2026-11-20", 21.9, 1), ("PARCEL-02", "2026-11-20", 37.9, 1)], cols)
df1.write.format("delta").mode("overwrite").save(path)
print("1. Après write :", spark.read.format("delta").load(path).count(), "lignes (attendu 2)")

# 2. MERGE = upsert
# PARCEL-01 existe -> update, PARCEL-03 -> insert
df2 = spark.createDataFrame(
    [("PARCEL-01", "2026-11-20", 99.0, 2), ("PARCEL-03", "2026-11-20", 30.0, 1)], cols)

(DeltaTable.forPath(spark, path).alias("t")
    .merge(df2.alias("s"), "t.parcel_id = s.parcel_id AND t.ts = s.ts")
    .whenMatchedUpdateAll(condition="s.version > t.version")   # le plus récent gagne
    .whenNotMatchedInsertAll()
    .execute())

result = spark.read.format("delta").load(path)
print("2. Après MERGE :", result.count(), "lignes (attendu 3)")
result.orderBy("parcel_id").show()
print("   PARCEL-01 doit avoir soil_moisture=99.0 et version=2 (mise à jour, pas de doublon)")

# 3. historique
print("3. Historique des versions (journal _delta_log) :")
spark.sql(f"DESCRIBE HISTORY delta.`{path}`").select("version", "operation").show(truncate=False)

# 4. time travel
print("4. Time travel : la version 0, avant le MERGE :")
spark.read.format("delta").option("versionAsOf", 0).load(path).orderBy("parcel_id").show()
print("   PARCEL-01 y vaut encore 21.9 : l'ancienne version n'est pas perdue.")

# 5. rollback
v_avant_erreur = spark.sql(f"DESCRIBE HISTORY delta.`{path}`").first()["version"]
spark.sql(f"UPDATE delta.`{path}` SET soil_moisture = 0")        # erreur volontaire : pas de WHERE
print("5. Après l'erreur :",
      spark.read.format("delta").load(path).agg(F.avg("soil_moisture")).first()[0], "(moyenne)")

spark.sql(f"RESTORE TABLE delta.`{path}` TO VERSION AS OF {v_avant_erreur}")
print("   Après RESTORE :",
      round(spark.read.format("delta").load(path).agg(F.avg("soil_moisture")).first()[0], 2),
      "(moyenne retrouvée)")
spark.sql(f"DESCRIBE HISTORY delta.`{path}`").select("version", "operation").show(truncate=False)
print("   RESTORE AJOUTE une version : l'erreur reste tracée pour l'audit.")

spark.stop()
