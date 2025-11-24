from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

# Configuration Spark + Delta Lake
builder = SparkSession.builder \
    .appName("TP5_Lakehouse_DeltaLake") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")

spark = configure_spark_with_delta_pip(builder).getOrCreate()

print("✅ Spark + Delta Lake initialisés avec succès!")
print(f"Version Spark: {spark.version}")

# Chargement des datasets (août + septembre)
df_august = spark.read.parquet("data/raw/yellow_tripdata_2025-08.parquet")
df_september = spark.read.parquet("data/raw/yellow_tripdata_2025-09.parquet")

# Combiner les deux mois
df = df_august.union(df_september)

# Renommer les colonnes pour correspondre au TP
df = df.withColumnRenamed("tpep_pickup_datetime", "pickup_datetime") \
       .withColumnRenamed("tpep_dropoff_datetime", "dropoff_datetime")

# Afficher un aperçu
print(f"\n📊 Nombre total de lignes: {df.count():,}")
print("\n🔍 Aperçu des données:")
df.select("pickup_datetime", "dropoff_datetime", "trip_distance", 
          "fare_amount", "payment_type", "passenger_count").show(5)

print("\n✅ Données chargées et prêtes pour la Bronze Layer!")
