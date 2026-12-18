"""Fonctions communes aux jobs Spark : session, MinIO, chemins du lac."""
import os
import socket

import boto3
from botocore.exceptions import ClientError
from delta.tables import DeltaTable
from pyspark.sql import SparkSession

# LAKE_BUCKET : pour tester dans un autre bucket
BUCKET = os.environ.get("LAKE_BUCKET", "datalakebigdata")
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:29092")
MINIO_URL = os.environ.get("MINIO_URL", "http://minio:9000")

LAKE = f"s3a://{BUCKET}"

# tables du lac
BRONZE_PATH = f"{LAKE}/bronze/sol"                  # messages bruts
SILVER_PATH = f"{LAKE}/silver/sol_silver"           # 1 ligne par (parcelle, ts)
QUARANTINE_PATH = f"{LAKE}/silver/quarantaine"      # mesures rejetées + motif
GOLD_DAILY_PATH = f"{LAKE}/gold/parcelle_daily"     # moyennes par parcelle et par jour
GOLD_RECO_PATH = f"{LAKE}/gold/recommandations"     # sortie du modèle
GOLD_EXPORT = f"{LAKE}/gold_export"                 # copie parquet lue par le dashboard
CHECKPOINT_BRONZE = f"{LAKE}/_checkpoints/bronze_sol"

# modèle
MODEL_PATH = f"{LAKE}/models/crop_rf"                # PipelineModel (RandomForest)
GOLD_IDEALS_PATH = f"{LAKE}/gold/crop_ideals"       # moyennes par culture (kaggle)
GOLD_METRICS_PATH = f"{LAKE}/gold/model_metrics"    # accuracy, f1...
GOLD_IMPORTANCE_PATH = f"{LAKE}/gold/feature_importance"

# csv montés dans jupyter / airflow (pas sur le worker) : lus avec pandas
DATA_DIR = os.environ.get("DATA_DIR", "/opt/spark-data")
KAGGLE_CSV = os.path.join(DATA_DIR, "crop_recommendation.csv")
PARCELS_CSV = os.path.join(DATA_DIR, "parcels_ref.csv")

# features du dataset kaggle
FEATURES = ["N", "P", "K", "temperature", "humidity", "ph", "rainfall"]

# bronze : message brut + infos kafka
BRONZE_DDL = """
    kafka_key STRING, raw_value STRING, topic STRING,
    kafka_partition INT, kafka_offset BIGINT, kafka_ts TIMESTAMP,
    ingested_at TIMESTAMP"""

# silver : colonnes typées, clé (parcel_id, ts)
SILVER_DDL = """
    event_id STRING, parcel_id STRING NOT NULL, ts TIMESTAMP NOT NULL, date DATE,
    lat DOUBLE, lon DOUBLE, soil_moisture DOUBLE,
    N DOUBLE, P DOUBLE, K DOUBLE, ph DOUBLE,
    air_temperature DOUBLE, air_humidity DOUBLE, rainfall_mm DOUBLE,
    kafka_ts TIMESTAMP, kafka_offset BIGINT, maj_le TIMESTAMP"""


def get_spark(app_name: str) -> SparkSession:
    """Session Spark (delta est configuré dans conf/spark-defaults.conf)."""
    master = os.environ.get("SPARK_MASTER", "spark://spark-master:7077")
    return (
        SparkSession.builder.master(master)
        .appName(app_name)
        .config("spark.driver.host", os.environ.get("DRIVER_HOST", socket.gethostname()))
        .config("spark.executor.memory", "1g")
        .config("spark.cores.max", "1")          # 1 coeur par job
        .config("spark.sql.session.timeZone", "UTC")
        # pas de barre de progression dans les logs airflow
        .config("spark.ui.showConsoleProgress", os.environ.get("SPARK_PROGRESS", "true"))
        .getOrCreate()
    )


def s3_client():
    """Client boto3 pour MinIO."""
    return boto3.client(
        "s3",
        endpoint_url=MINIO_URL,
        aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID", "admin"),
        aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY", "password"),
        region_name="us-east-1",
    )


def ensure_bucket():
    s3 = s3_client()
    try:
        s3.head_bucket(Bucket=BUCKET)
    except ClientError:
        s3.create_bucket(Bucket=BUCKET)
        print(f"Bucket {BUCKET} créé")


def ensure_delta(spark, path, ddl, partition=None):
    """Crée la table delta vide si besoin (le MERGE a besoin d'une table cible)."""
    if DeltaTable.isDeltaTable(spark, path):
        return False
    writer = spark.createDataFrame([], ddl).write.format("delta")
    if partition:
        writer = writer.partitionBy(partition)
    writer.save(path)
    print(f"Table Delta créée : {path}")
    return True


def history(spark, path, n=20):
    """DESCRIBE HISTORY d'une table delta."""
    return spark.sql(f"DESCRIBE HISTORY delta.`{path}` LIMIT {n}").select(
        "version", "timestamp", "operation", "operationMetrics"
    )


def count_delta(spark, path):
    """Nombre de lignes, 0 si la table n'existe pas."""
    if not DeltaTable.isDeltaTable(spark, path):
        return 0
    return spark.read.format("delta").load(path).count()


def read_csv_small(spark, path):
    """Petit csv local -> DataFrame spark. utf-8-sig : accepte le BOM ajouté par Excel."""
    import pandas as pd
    return spark.createDataFrame(pd.read_csv(path, encoding="utf-8-sig"))


def write_gold(df, name, export_parquet=True):
    """Écrit gold/<name> en delta, et une copie parquet dans gold_export/<name> pour le dashboard."""
    path = f"{LAKE}/gold/{name}"
    (df.coalesce(1).write.format("delta").mode("overwrite")
       .option("overwriteSchema", "true").save(path))
    if export_parquet:
        df.coalesce(1).write.mode("overwrite").parquet(f"{GOLD_EXPORT}/{name}")
    print(f"Gold « {name} » écrit : {df.count()} lignes -> {path}")
    return path
