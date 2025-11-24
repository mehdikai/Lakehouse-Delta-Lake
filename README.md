# TP5 - Mini Lakehouse avec Delta Lake 🏗️

[![Python](https://img.shields.io/badge/Python-3.12+-blue.svg)](https://www.python.org/)
[![PySpark](https://img.shields.io/badge/PySpark-4.0.1-orange.svg)](https://spark.apache.org/)
[![Delta Lake](https://img.shields.io/badge/Delta%20Lake-4.0.0-green.svg)](https://delta.io/)
[![License](https://img.shields.io/badge/License-Academic-yellow.svg)](LICENSE)

## 📋 Description

Projet académique de construction d'une **architecture Lakehouse** (Bronze → Silver → Gold) utilisant **PySpark** et **Delta Lake**, inspiré de l'architecture **Databricks Medallion**.

Ce projet démontre les principes fondamentaux d'une plateforme de données moderne : ingestion brute, transformation, validation, requêtes analytiques et optimisation des performances.

**🎓 Contexte académique**
- **Master** : DSBD (Data Science & Big Data)
- **Semestre** : 3
- **Année universitaire** : 2025-2026


---

## 🎯 Objectifs pédagogiques

- ✅ Comprendre l'architecture **Lakehouse** multi-couches
- ✅ Maîtriser **Delta Lake** pour la fiabilité des données (transactions ACID)
- ✅ Pratiquer **PySpark** pour le traitement distribué de données
- ✅ Appliquer des **transformations** de nettoyage et normalisation
- ✅ Optimiser les performances avec **OPTIMIZE** et **ZORDER**
- ✅ Effectuer des **analyses SQL** sur des données volumineuses

---

## 🏗️ Architecture Lakehouse

Ce projet implémente l'architecture **Medallion** de Databricks :

```
┌─────────────────────────────────────────────────────────────────┐
│                      NYC Taxi Data (Parquet)                    │
│                     7.8M lignes - Août/Sept 2025                │
└─────────────────────┬───────────────────────────────────────────┘
                      │
                      ▼
        ┌─────────────────────────────┐
        │   🥉 BRONZE LAYER (Raw)     │
        │  • Données brutes            │
        │  • Aucune transformation     │
        │  • Format: Delta Lake        │
        │  • Source de vérité          │
        └──────────┬──────────────────┘
                   │ Filtrage + Typage
                   ▼
        ┌─────────────────────────────┐
        │   🥈 SILVER LAYER (Clean)   │
        │  • Données nettoyées         │
        │  • Typées & validées         │
        │  • Format: Delta Lake        │
        │  • Prête pour l'analyse      │
        └──────────┬──────────────────┘
                   │ Agrégations
                   ▼
        ┌─────────────────────────────┐
        │   🥇 GOLD LAYER (Business)  │
        │  • Données agrégées          │
        │  • Optimisées pour BI        │
        │  • Format: Delta Lake        │
        │  • Prête pour ML/Dashboards  │
        └─────────────────────────────┘
```

---

## 🛠️ Technologies utilisées

| Technologie | Version | Rôle |
|-------------|---------|------|
| **Apache Spark** | 4.0.1 | Moteur de traitement distribué |
| **Delta Lake** | 4.0.0 | Couche de stockage ACID |
| **PySpark** | 4.0.1 | API Python pour Spark |
| **Python** | 3.12+ | Langage de programmation |
| **Parquet** | - | Format de données source |
| **Ubuntu** | 24.04 LTS | Système d'exploitation |
| **Java** | OpenJDK 11 | Requis pour Spark |

---

## 📁 Structure du projet

```
TP5_Lakehouse/
│
├── data/
│   ├── raw/                          # 📦 Données source (Parquet)
│   │   ├── yellow_tripdata_2025-08.parquet
│   │   └── yellow_tripdata_2025-09.parquet
│   │
│   ├── bronze/                       # 🥉 Bronze Layer (Delta)
│   │   └── taxi/
│   │
│   ├── silver/                       # 🥈 Silver Layer (Delta)
│   │   └── taxi/
│   │
│   └── gold/                         # 🥇 Gold Layer (Delta)
│       └── taxi/
│
├── scripts/                          # 🐍 Scripts Python
│   ├── 01_init_spark.py             # Initialisation Spark + Delta
│   ├── 02_bronze_ingestion.py       # Ingestion Bronze Layer
│   ├── 03_silver_transformation.py  # Transformation Silver Layer
│   ├── 04_validation.py             # Validation Bronze ↔ Silver
│   ├── 05_sql_queries.py            # Requêtes SQL analytiques
│   └── 06_optimize.py               # Optimisation OPTIMIZE + ZORDER
│
├── notebooks/                        # 📓 Jupyter Notebooks (optionnel)
│   └── exploration.ipynb
│
├── venv/                             # 🐍 Environnement virtuel Python
│
├── .gitignore                        # 🚫 Fichiers exclus de Git
├── README.md                         # 📖 Ce fichier
└── RAPPORT.md                        # 📄 Rapport de projet complet
```

---

## 📊 Description des données

**Dataset** : **NYC Taxi Trip Records**  
**Source officielle** : [NYC Taxi & Limousine Commission](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)

### Volume
- **Nombre de lignes** : ~7,825,106 trajets
- **Période** : Août et Septembre 2025
- **Format original** : Apache Parquet (compressé)
- **Taille** : ~135 MB

### Colonnes principales

| Colonne | Type | Description |
|---------|------|-------------|
| `pickup_datetime` | Timestamp | Date/heure de prise en charge |
| `dropoff_datetime` | Timestamp | Date/heure de dépose |
| `trip_distance` | Double | Distance du trajet (miles) |
| `fare_amount` | Double | Montant de la course ($) |
| `payment_type` | Integer | Type de paiement (1=Carte, 2=Cash, etc.) |
| `passenger_count` | Integer | Nombre de passagers |

### Colonnes supplémentaires
- `VendorID`, `PULocationID`, `DOLocationID`
- `tip_amount`, `tolls_amount`, `extra`, `mta_tax`
- `improvement_surcharge`, `Airport_fee`, `cbd_congestion_fee`

---

## 🚀 Installation et exécution

### Prérequis

- **Système d'exploitation** : Ubuntu 20.04+ (ou autre Linux)
- **Python** : 3.8 ou supérieur
- **Java** : OpenJDK 11 ou supérieur
- **RAM** : 4 GB minimum (8 GB recommandé)
- **Espace disque** : 2 GB libre

### Étape 1 : Cloner le projet

```bash
git clone https://github.com/VOTRE_USERNAME/TP5_Lakehouse_DeltaLake.git
cd TP5_Lakehouse_DeltaLake
```

### Étape 2 : Installer Java (si nécessaire)

```bash
sudo apt update
sudo apt install openjdk-11-jdk -y
java -version  # Vérifier l'installation
```

### Étape 3 : Créer un environnement virtuel Python

```bash
python3 -m venv venv
source venv/bin/activate  # Sur Linux/Mac
# OU
venv\Scripts\activate     # Sur Windows
```

### Étape 4 : Installer les dépendances Python

```bash
pip install --upgrade pip
pip install pyspark==4.0.1 delta-spark==4.0.0 pandas pyarrow
```

### Étape 5 : Télécharger les données

1. Allez sur : https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
2. Téléchargez **Yellow Taxi Trip Records** pour :
   - Août 2025 (ou 2024)
   - Septembre 2025 (ou 2024)
3. Placez les fichiers `.parquet` dans `data/raw/`

**Alternative rapide** (si disponible via wget) :
```bash
cd data/raw/
wget https://example.com/yellow_tripdata_2025-08.parquet
wget https://example.com/yellow_tripdata_2025-09.parquet
```

### Étape 6 : Vérifier la structure

```bash
tree -L 2  # Sur Linux
# OU
ls -R      # Alternative
```

---

## 🏃 Exécution du pipeline

### Option 1 : Exécution manuelle (recommandée pour apprendre)

```bash
# Activer l'environnement virtuel
source venv/bin/activate

# Exécuter les scripts dans l'ordre
python3 scripts/01_init_spark.py
python3 scripts/02_bronze_ingestion.py
python3 scripts/03_silver_transformation.py
python3 scripts/04_validation.py
python3 scripts/05_sql_queries.py
python3 scripts/06_optimize.py
```

### Option 2 : Script bash d'exécution automatique

Créez un fichier `run_pipeline.sh` :

```bash
#!/bin/bash
set -e

echo "🚀 Démarrage du pipeline Lakehouse..."

source venv/bin/activate

echo "📥 1/6 - Initialisation Spark + Delta Lake..."
python3 scripts/01_init_spark.py

echo "🥉 2/6 - Ingestion Bronze Layer..."
python3 scripts/02_bronze_ingestion.py

echo "🥈 3/6 - Transformation Silver Layer..."
python3 scripts/03_silver_transformation.py

echo "✅ 4/6 - Validation Bronze → Silver..."
python3 scripts/04_validation.py

echo "📊 5/6 - Requêtes SQL analytiques..."
python3 scripts/05_sql_queries.py

echo "⚡ 6/6 - Optimisation OPTIMIZE + ZORDER..."
python3 scripts/06_optimize.py

echo "🎉 Pipeline terminé avec succès!"
```

Rendez-le exécutable et lancez-le :
```bash
chmod +x run_pipeline.sh
./run_pipeline.sh
```

---

## 📊 Requêtes SQL disponibles

Le script `05_sql_queries.py` exécute 9 requêtes analytiques :

1. **COUNT(*)** - Vérification générale du nombre de trajets
2. **Distance moyenne par type de paiement** - Analyse des comportements de paiement
3. **Trajets de plus de 5 km** - Filtrage des longues distances
4. **Statistiques journalières** - Nombre de trajets, distance et tarif moyens par jour
5. **Jours les plus chargés** - Top 10 des jours avec le plus de trajets
6. **Distribution des passagers** - Répartition par nombre de passagers
7. **Prix par kilomètre** - Top 10 des trajets les plus chers par km
8. **Trajets incohérents** - Détection d'anomalies (distance courte + tarif élevé)
9. **Durée du trajet** - Top 10 des trajets les plus longs en minutes

---

## ⚡ Optimisations implémentées

### OPTIMIZE
Consolide les petits fichiers Parquet en fichiers plus volumineux pour réduire les opérations I/O.

```python
delta_table.optimize().executeCompaction()
```

### ZORDER
Réorganise physiquement les données pour co-localiser les valeurs similaires des colonnes spécifiées.

```python
delta_table.optimize().executeZOrderBy("payment_type", "pickup_datetime")
```

**Bénéfices** :
- ⚡ Requêtes jusqu'à **10x plus rapides** sur les colonnes indexées
- 📉 Réduction de la quantité de données lues lors des filtres
- 🚀 Amélioration drastique des performances pour les requêtes fréquentes


## 🐛 Dépannage

### Problème : `Java not found`
```bash
sudo apt install openjdk-11-jdk -y
export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
```

### Problème : `pyspark.errors.exceptions.captured.AnalysisException`
Vérifiez que les fichiers Parquet sont bien dans `data/raw/` avec les bons noms.

### Problème : `ModuleNotFoundError: No module named 'delta'`
```bash
pip install delta-spark
```

### Problème : Manque de mémoire
Ajoutez cette configuration au début de chaque script :
```python
spark = SparkSession.builder \
    .config("spark.driver.memory", "4g") \
    .getOrCreate()
```

---

## 📚 Ressources utiles

### Documentation officielle
- **Delta Lake** : https://docs.delta.io/latest/index.html
- **PySpark** : https://spark.apache.org/docs/latest/api/python/
- **Apache Spark** : https://spark.apache.org/docs/latest/

### Tutoriels
- **Databricks Medallion Architecture** : https://www.databricks.com/glossary/medallion-architecture
- **Delta Lake Quick Start** : https://docs.delta.io/latest/quick-start.html

### Données
- **NYC TLC Trip Record Data** : https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page

---

## 🤝 Contribution

Ce projet est réalisé dans un cadre académique. Les contributions sont les bienvenues pour :
- Ajouter de nouvelles requêtes SQL
- Implémenter la Gold Layer
- Améliorer les optimisations
- Ajouter des tests unitaires
- Créer des visualisations (Matplotlib, Plotly)

### Pour contribuer :
```bash
# Fork le projet
# Créer une branche
git checkout -b feature/nouvelle-fonctionnalite

# Commit et push
git commit -m "Ajout d'une nouvelle fonctionnalité"
git push origin feature/nouvelle-fonctionnalite

# Créer une Pull Request
```

---

## 👨‍🎓 Auteur

**EL KAISSOUNI ELMEHDI**  
📧 Email : elkaissounielmehdi@gmail.com
🎓 Master DSBD - Semestre 3  
🏫 Année universitaire : 2025-2026

---

## 📄 Licence

Tous droits réservés à des fins pédagogiques.

## 📊 Statistiques du projet

![Python](https://img.shields.io/badge/Python-100%25-blue)
![Lines of Code](https://img.shields.io/badge/Lines%20of%20Code-~500-green)
![Data Processed](https://img.shields.io/badge/Data%20Processed-7.8M%20rows-orange)

---

**⭐ Si ce projet vous a été utile, n'hésitez pas à lui donner une étoile sur GitHub !**

---

*Dernière mise à jour : Novembre 2025*
