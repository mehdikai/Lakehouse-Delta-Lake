from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

builder = SparkSession.builder \
    .appName("Validation_Bronze_Silver") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")

spark = configure_spark_with_delta_pip(builder).getOrCreate()

# Charger Bronze et Silver
bronze_df = spark.read.format("delta").load("data/bronze/taxi")
silver_df = spark.read.format("delta").load("data/silver/taxi")

# Créer des tables SQL temporaires
bronze_df.createOrReplaceTempView("taxi_bronze")
silver_df.createOrReplaceTempView("taxi_silver")

print("✅ Tables SQL créées : taxi_bronze, taxi_silver")

# Compter les lignes
count_bronze = spark.sql("SELECT COUNT(*) as count FROM taxi_bronze").collect()[0]['count']
count_silver = spark.sql("SELECT COUNT(*) as count FROM taxi_silver").collect()[0]['count']

print(f"\n📊 Nombre de lignes Bronze : {count_bronze:,}")
print(f"📊 Nombre de lignes Silver : {count_silver:,}")
print(f"📉 Lignes filtrées : {count_bronze - count_silver:,}")

if count_bronze != count_silver:
    print("\n⚠️  Les deux valeurs sont différentes car la Silver Layer filtre les données invalides")
    print("   (distances négatives/nulles, montants négatifs, etc.)")
