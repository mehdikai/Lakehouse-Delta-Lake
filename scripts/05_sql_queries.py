from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

builder = SparkSession.builder \
    .appName("SQL_Queries_Silver") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")

spark = configure_spark_with_delta_pip(builder).getOrCreate()

# Charger Silver Layer
silver_df = spark.read.format("delta").load("data/silver/taxi")
silver_df.createOrReplaceTempView("taxi_silver")

print("=" * 80)
print("REQUÊTES SQL SUR LA SILVER LAYER")
print("=" * 80)

# 1. COUNT(*) – Vérification générale
print("\n1️⃣  COUNT(*) – Vérification générale")
spark.sql("SELECT COUNT(*) as total_trips FROM taxi_silver").show()

# 2. Distance moyenne par type de paiement
print("\n2️⃣  Distance moyenne par type de paiement")
spark.sql("""
    SELECT payment_type, 
           ROUND(AVG(trip_distance), 2) as avg_distance
    FROM taxi_silver
    GROUP BY payment_type
    ORDER BY payment_type
""").show()

# 3. Trajets de plus de 5 km
print("\n3️⃣  Trajets de plus de 5 km")
spark.sql("""
    SELECT COUNT(*) as trips_over_5km
    FROM taxi_silver
    WHERE trip_distance > 5
""").show()

# 4. Statistiques journalières
print("\n4️⃣  Statistiques journalières (5 premiers jours)")
spark.sql("""
    SELECT DATE(pickup_datetime) as date,
           COUNT(*) as num_trips,
           ROUND(AVG(trip_distance), 2) as avg_distance,
           ROUND(AVG(fare_amount), 2) as avg_fare
    FROM taxi_silver
    GROUP BY DATE(pickup_datetime)
    ORDER BY date
    LIMIT 5
""").show()

# 5. Jours les plus chargés
print("\n5️⃣  Top 10 jours les plus chargés")
spark.sql("""
    SELECT DATE(pickup_datetime) as date,
           COUNT(*) as num_trips
    FROM taxi_silver
    GROUP BY DATE(pickup_datetime)
    ORDER BY num_trips DESC
    LIMIT 10
""").show()

# 6. Distribution des passagers
print("\n6️⃣  Distribution du nombre de passagers")
spark.sql("""
    SELECT passenger_count,
           COUNT(*) as num_trips
    FROM taxi_silver
    GROUP BY passenger_count
    ORDER BY passenger_count
""").show()

# 7. Prix par kilomètre
print("\n7️⃣  Top 10 trajets les plus chers par km")
spark.sql("""
    SELECT pickup_datetime,
           trip_distance,
           fare_amount,
           ROUND(fare_amount / trip_distance, 2) as price_per_km
    FROM taxi_silver
    WHERE trip_distance > 0
    ORDER BY price_per_km DESC
    LIMIT 10
""").show(truncate=False)

# 8. Trajets incohérents
print("\n8️⃣  Trajets incohérents (distance < 0.5 ET fare > 20)")
spark.sql("""
    SELECT pickup_datetime, trip_distance, fare_amount
    FROM taxi_silver
    WHERE trip_distance < 0.5 AND fare_amount > 20
    LIMIT 10
""").show()

# 9. Durée du trajet
print("\n9️⃣  Top 10 trajets les plus longs (en minutes)")
spark.sql("""
    SELECT pickup_datetime,
           dropoff_datetime,
           trip_distance,
           ROUND((UNIX_TIMESTAMP(dropoff_datetime) - UNIX_TIMESTAMP(pickup_datetime)) / 60, 2) as duration_minutes
    FROM taxi_silver
    ORDER BY duration_minutes DESC
    LIMIT 10
""").show(truncate=False)

print("\n✅ Toutes les requêtes SQL exécutées avec succès!")
