"""Bronze -> Silver : parsing du json, quarantaine, dédoublonnage, puis MERGE.

Clé : (parcel_id, ts). Si une mesure arrive deux fois, la plus récente (kafka_ts) gagne.

    docker compose exec jupyter python /opt/spark-jobs/02_bronze_to_silver.py
"""
from delta.tables import DeltaTable
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

from common import (BRONZE_PATH, QUARANTINE_PATH, SILVER_DDL, SILVER_PATH,
                    ensure_delta, get_spark, history)

spark = get_spark("bronze_to_silver")
spark.sparkContext.setLogLevel("WARN")

# format du message envoyé par le simulateur
SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("parcel_id", StringType()),
    StructField("ts", StringType()),
    StructField("lat", DoubleType()),
    StructField("lon", DoubleType()),
    StructField("soil_moisture", DoubleType()),
    StructField("N", DoubleType()),
    StructField("P", DoubleType()),
    StructField("K", DoubleType()),
    StructField("ph", DoubleType()),
    StructField("air_temperature", DoubleType()),
    StructField("air_humidity", DoubleType()),
    StructField("rainfall_mm", DoubleType()),
])

# colonnes silver, dans l'ordre du DDL
COLONNES_SILVER = [c.strip().split()[0] for c in SILVER_DDL.replace("NOT NULL", "").split(",")]


def motif_rejet():
    """Motif du rejet, ou NULL si la mesure est valide."""
    # les NULL d'abord : between() renvoie NULL sur une valeur manquante
    return (F.when(F.col("parcel_id").isNull(), "parcel_id manquant")
             .when(F.col("ts").isNull(), "horodatage illisible")
             .when(F.col("soil_moisture").isNull(), "humidité du sol manquante")
             .when(F.col("ph").isNull(), "pH manquant")
             .when(F.col("N").isNull() | F.col("P").isNull() | F.col("K").isNull(), "N, P ou K manquant")
             .when(~F.col("soil_moisture").between(0, 100), "humidité du sol hors plage 0-100")
             .when(~F.col("ph").between(0, 14), "pH hors plage 0-14")
             .when(~F.col("N").between(0, 300) | ~F.col("P").between(0, 300)
                   | ~F.col("K").between(0, 350), "N, P ou K hors plage"))


# 1. lire Bronze
bronze = spark.read.format("delta").load(BRONZE_PATH)
print("Lignes Bronze :", bronze.count())

parsed = (
    bronze
    .withColumn("e", F.from_json("raw_value", SCHEMA))
    .select("e.*", "kafka_ts", "kafka_offset")
    .withColumn("ts", F.to_timestamp("ts"))
    .withColumn("date", F.to_date("ts"))
    .withColumn("maj_le", F.current_timestamp())
    .persist()
)

# 2. contrôle qualité
controle = parsed.withColumn("motif", motif_rejet())
rejets = controle.filter("motif IS NOT NULL")
nb_rejets = rejets.count()

if nb_rejets:
    # overwrite : on relit tout bronze à chaque fois, un append dupliquerait les rejets
    (rejets.withColumn("mis_en_quarantaine_le", F.current_timestamp())
           .write.format("delta").mode("overwrite")
           .option("overwriteSchema", "true").save(QUARANTINE_PATH))
    print(f"Quarantaine : {nb_rejets} mesures rejetées (écrites avec leur motif)")
    rejets.groupBy("motif").count().orderBy(F.desc("count")).show(truncate=False)
else:
    print("Quarantaine : aucune mesure rejetée dans ce lot")

# 3. dédoublonnage
# on garde la ligne la plus récente par (parcel_id, ts)
fenetre = Window.partitionBy("parcel_id", "ts").orderBy(
    F.col("kafka_ts").desc(), F.col("kafka_offset").desc())
source = (controle.filter("motif IS NULL")
          .withColumn("_rang", F.row_number().over(fenetre))
          .filter("_rang = 1")
          .select(*COLONNES_SILVER))
nb_source = source.count()
print("Lignes valides après dédoublonnage :", nb_source)

# 4. MERGE dans Silver
ensure_delta(spark, SILVER_PATH, SILVER_DDL, partition="parcel_id")

(DeltaTable.forPath(spark, SILVER_PATH).alias("t")
    .merge(source.alias("s"), "t.parcel_id = s.parcel_id AND t.ts = s.ts")
    .whenMatchedUpdateAll(condition="s.kafka_ts > t.kafka_ts")   # le plus récent gagne
    .whenNotMatchedInsertAll()
    .execute())

# 5. vérifications
table = spark.read.format("delta").load(SILVER_PATH)
print("\nLignes dans la table Silver :", table.count())
table.groupBy("parcel_id").count().orderBy("parcel_id").show()

derniere = spark.sql(f"DESCRIBE HISTORY delta.`{SILVER_PATH}` LIMIT 1").first()
metriques = derniere["operationMetrics"] or {}
print(f"Dernier MERGE (version {derniere['version']}) : "
      f"{metriques.get('numTargetRowsInserted', '?')} insérées, "
      f"{metriques.get('numTargetRowsUpdated', '?')} mises à jour, "
      f"{metriques.get('numTargetRowsDeleted', '?')} supprimées")
print("Si vous relancez ce job sans nouvelles données : 0 insérée, 0 mise à jour.\n")

print("Historique de la table Silver :")
history(spark, SILVER_PATH, 10).show(truncate=False)

print(f"Bilan : Bronze {bronze.count()}  =  Silver {table.count()} "
      f"+ quarantaine + doublons écartés")
parsed.unpersist()
spark.stop()
