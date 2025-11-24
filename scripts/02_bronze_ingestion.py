from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

# Réinitialiser Spark + Delta
builder = SparkSession.builder \
    .appName("Bronze_Layer_Ingestion") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")

spark = configure_spark_with_delta_pip(builder).getOrCreate()

# Recharger les données
df_august = spark.read.parquet("data/raw/yellow_tripdata_2025-08.parquet")
df_september = spark.read.parquet("data/raw/yellow_tripdata_2025-09.parquet")

df = df_august.union(df_september)

df = df.withColumnRenamed("tpep_pickup_datetime", "pickup_datetime") \
       .withColumnRenamed("tpep_dropoff_datetime", "dropoff_datetime")

print(f"📥 Ingestion Bronze Layer - {df.count():,} lignes")

# 🔥 Écriture en format Delta (Bronze Layer)
df.write.format("delta").mode("overwrite").save("data/bronze/taxi")

print("✅ Bronze Layer créée avec succès dans 'data/bronze/taxi/'")

# Vérification
bronze_df = spark.read.format("delta").load("data/bronze/taxi")
print(f"🔍 Vérification Bronze : {bronze_df.count():,} lignes stockées")
