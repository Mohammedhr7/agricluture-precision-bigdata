"""Kafka (topic sol) -> bronze/sol, sans transformation.

Par défaut (availableNow) : lit les nouveaux messages puis s'arrête. --continuous pour tourner en continu.

    docker compose exec jupyter python /opt/spark-jobs/01_kafka_to_bronze.py
"""
import argparse

from pyspark.sql import functions as F

from common import (BRONZE_DDL, BRONZE_PATH, CHECKPOINT_BRONZE, KAFKA_BOOTSTRAP,
                    ensure_bucket, ensure_delta, get_spark, history)

ap = argparse.ArgumentParser()
ap.add_argument("--topic", default="sol")
ap.add_argument("--continuous", action="store_true")
args = ap.parse_args()

spark = get_spark("kafka_to_bronze")
spark.sparkContext.setLogLevel("WARN")
ensure_bucket()
ensure_delta(spark, BRONZE_PATH, BRONZE_DDL)      # table vide au premier lancement

stream = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", args.topic)
    .option("startingOffsets", "earliest")      # seulement au premier lancement
    .option("maxOffsetsPerTrigger", 5000)       # max 5000 messages par micro-batch
    .option("failOnDataLoss", "false")
    .load()
)

bronze = stream.select(
    F.col("key").cast("string").alias("kafka_key"),
    F.col("value").cast("string").alias("raw_value"),          # json brut
    F.col("topic"),
    F.col("partition").alias("kafka_partition"),
    F.col("offset").alias("kafka_offset"),
    F.col("timestamp").alias("kafka_ts"),
    F.current_timestamp().alias("ingested_at"),
)

writer = (
    bronze.writeStream.format("delta")
    .option("checkpointLocation", CHECKPOINT_BRONZE)           # offsets déjà lus
    .outputMode("append")
)
writer = writer.trigger(processingTime="10 seconds") if args.continuous else writer.trigger(availableNow=True)

query = writer.start(BRONZE_PATH)
query.awaitTermination()

print("Bronze à jour :", spark.read.format("delta").load(BRONZE_PATH).count(), "messages")
print("Historique de la table Bronze :")
history(spark, BRONZE_PATH, 5).show(truncate=False)
spark.stop()
