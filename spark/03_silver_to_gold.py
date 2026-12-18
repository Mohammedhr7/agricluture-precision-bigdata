"""Silver -> Gold : moyennes par parcelle et par jour (gold/parcelle_daily).

    docker compose exec jupyter python /opt/spark-jobs/03_silver_to_gold.py
"""
from common import GOLD_DAILY_PATH, SILVER_PATH, get_spark, history, write_gold

spark = get_spark("silver_to_gold")
spark.sparkContext.setLogLevel("WARN")

spark.read.format("delta").load(SILVER_PATH).createOrReplaceTempView("sol_silver")

# colonnes lues par le job 05 et le dashboard : ne pas les renommer
daily = spark.sql("""
    SELECT
        parcel_id,
        date,
        FIRST(lat)                        AS lat,
        FIRST(lon)                        AS lon,
        ROUND(AVG(soil_moisture), 2)      AS avg_moisture,
        ROUND(AVG(N), 1)                  AS avg_N,
        ROUND(AVG(P), 1)                  AS avg_P,
        ROUND(AVG(K), 1)                  AS avg_K,
        ROUND(AVG(ph), 2)                 AS avg_ph,
        ROUND(AVG(air_temperature), 2)    AS avg_air_temperature,
        ROUND(AVG(air_humidity), 2)       AS avg_air_humidity,
        ROUND(SUM(rainfall_mm), 2)        AS rain_total_mm,     -- somme, pas moyenne
        COUNT(*)                          AS n_readings,
        -- min / max pour les alertes
        ROUND(MIN(soil_moisture), 2)      AS min_moisture,
        ROUND(MAX(soil_moisture), 2)      AS max_moisture
    FROM sol_silver
    GROUP BY parcel_id, date
    ORDER BY date, parcel_id
""")

write_gold(daily, "parcelle_daily")

print("\nLes 10 premières lignes de gold/parcelle_daily :")
spark.read.format("delta").load(GOLD_DAILY_PATH).orderBy("date", "parcel_id").show(10)

print("Jours couverts par parcelle :")
spark.sql("""
    SELECT parcel_id, COUNT(DISTINCT date) AS nb_jours,
           MIN(date) AS premier_jour, MAX(date) AS dernier_jour
    FROM sol_silver GROUP BY parcel_id ORDER BY parcel_id
""").show()

print("Historique de la table Gold :")
history(spark, GOLD_DAILY_PATH, 5).show(truncate=False)
spark.stop()
