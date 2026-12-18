"""Contrôle qualité de Silver (entre Silver et Gold dans le DAG).

Si un contrôle échoue : code de sortie 1, la tâche Airflow échoue et Gold n'est pas recalculé.
Résultat écrit dans gold/data_quality.

    docker compose exec jupyter python /opt/spark-jobs/quality_check.py
"""
import sys
import time

from pyspark.sql import functions as F

from common import (BRONZE_PATH, PARCELS_CSV, QUARANTINE_PATH, SILVER_PATH, count_delta,
                    get_spark, read_csv_small, write_gold)

spark = get_spark("quality_check")
spark.sparkContext.setLogLevel("WARN")

silver = spark.read.format("delta").load(SILVER_PATH).cache()
n_silver = silver.count()
n_bronze = count_delta(spark, BRONZE_PATH)
n_quarantaine = count_delta(spark, QUARANTINE_PATH)

resultats = []      # (contrôle, valeur mesurée, OK ?)


def controle(nom, valeur, ok):
    resultats.append((nom, str(valeur), bool(ok)))


controle("Silver non vide", n_silver, n_silver > 0)

cles_nulles = silver.filter(F.col("parcel_id").isNull() | F.col("ts").isNull()).count()
controle("Clés (parcel_id, ts) manquantes", cles_nulles, cles_nulles == 0)

doublons = silver.groupBy("parcel_id", "ts").count().filter("count > 1").count()
controle("Doublons de clé dans Silver", doublons, doublons == 0)

hors_plage = silver.filter(~F.col("soil_moisture").between(0, 100) | ~F.col("ph").between(0, 14)
                           | (F.col("N") < 0) | (F.col("P") < 0) | (F.col("K") < 0)).count()
controle("Valeurs hors plage physique", hors_plage, hors_plage == 0)

attendues = {r.parcel_id for r in read_csv_small(spark, PARCELS_CSV).select("parcel_id").collect()}
presentes = {r.parcel_id for r in silver.select("parcel_id").distinct().collect()}
manquantes = sorted(attendues - presentes)
controle("Parcelles sans aucune mesure", ", ".join(manquantes) or "aucune", not manquantes)

doublons_ecartes = n_bronze - n_silver - n_quarantaine
controle(f"Bilan Bronze {n_bronze} = Silver {n_silver} + quarantaine {n_quarantaine} + doublons",
         doublons_ecartes, doublons_ecartes >= 0)

# rapport
largeur = max(len(r[0]) for r in resultats)
print("\n=== Contrôle qualité ===")
for nom, valeur, ok in resultats:
    print(f"  {'OK  ' if ok else 'ÉCHEC'}  {nom:{largeur}s}  -> {valeur}")

maintenant = time.strftime("%Y-%m-%d %H:%M:%S")
rapport = spark.createDataFrame([(maintenant, n, v, ok) for n, v, ok in resultats],
                                "checked_at STRING, check_name STRING, value STRING, passed BOOLEAN")
write_gold(rapport, "data_quality")
spark.stop()

echecs = [r for r in resultats if not r[2]]
if echecs:
    print(f"\n{len(echecs)} contrôle(s) en échec : on arrête le pipeline ici.")
    sys.exit(1)
print("\nTous les contrôles sont passés.")
