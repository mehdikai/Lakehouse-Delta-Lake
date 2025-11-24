from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable

builder = SparkSession.builder \
    .appName("Optimize_Silver_Layer") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")

spark = configure_spark_with_delta_pip(builder).getOrCreate()

print("🔧 Optimisation de la Silver Layer avec OPTIMIZE + ZORDER")

# Charger la table Delta
delta_table = DeltaTable.forPath(spark, "data/silver/taxi")

# Optimiser avec ZORDER sur les colonnes fréquemment filtrées
print("\n⚙️  Exécution de OPTIMIZE + ZORDER...")
delta_table.optimize().executeZOrderBy("payment_type", "pickup_datetime")

print("\n✅ Optimisation terminée!")
print("📌 Les fichiers Delta sont maintenant réorganisés pour des requêtes plus rapides")
print("   sur payment_type et pickup_datetime")
