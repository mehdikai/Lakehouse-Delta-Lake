from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp
from delta import configure_spark_with_delta_pip

# Initialisation Spark
builder = SparkSession.builder \
    .appName("Silver_Layer_Transformation") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")

spark = configure_spark_with_delta_pip(builder).getOrCreate()

# Charger la Bronze Layer
bronze_df = spark.read.format("delta").load("data/bronze/taxi")

print(f"📖 Lecture Bronze Layer : {bronze_df.count():,} lignes")

# 🧹 Transformations Silver : nettoyage et typage
silver_df = bronze_df \
    .withColumn("trip_distance", col("trip_distance").cast("double")) \
    .withColumn("fare_amount", col("fare_amount").cast("double")) \
    .withColumn("passenger_count", col("passenger_count").cast("int")) \
    .withColumn("pickup_datetime", to_timestamp("pickup_datetime")) \
    .withColumn("dropoff_datetime", to_timestamp("dropoff_datetime")) \
    .filter(col("trip_distance") > 0) \
    .filter(col("fare_amount") > 0) \
    .filter(col("passenger_count") > 0)

print(f"🧼 Données nettoyées : {silver_df.count():,} lignes (après filtrage)")

# Écriture Silver Layer
silver_df.write.format("delta").mode("overwrite").save("data/silver/taxi")

print("✅ Silver Layer créée avec succès dans 'data/silver/taxi/'")

# Vérification
silver_check = spark.read.format("delta").load("data/silver/taxi")
print(f"🔍 Vérification Silver : {silver_check.count():,} lignes stockées")
