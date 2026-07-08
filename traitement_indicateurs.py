# -*- coding: utf-8 -*-
# =============================================================================
# traitement_indicateurs.py
# Projet : Entrepôt Résilient (HDFS & Apache Spark) — TP 3
# Description : Pipeline de traitement distribué PySpark qui :
#               1. Lit les fichiers CSV de commandes brutes depuis HDFS
#               2. Applique un typage strict via un schéma explicite (StructType)
#               3. Calcule des indicateurs métier agrégés par entrepôt et par date
#               4. Exporte les résultats au format Parquet optimisé dans HDFS
#
# Agrégations calculées (avec étiquettes en français) :
#   - chiffre_affaires_total : Somme de (quantite × prix_unitaire)
#   - nombre_commandes       : Nombre de commandes uniques (COUNT DISTINCT)
#   - panier_moyen           : Chiffre d'affaires / Nombre de commandes
#
# Exécution :
#   docker exec spark-master spark-submit \
#       --master spark://spark-master:7077 \
#       /opt/spark-apps/traitement_indicateurs.py
# =============================================================================

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField,
    StringType, DateType, IntegerType, DoubleType
)
from pyspark.sql import functions as F

# =============================================================================
# SECTION 1 : Initialisation de la session Spark
# Configuration pour communiquer nativement avec HDFS via le protocole hdfs://
# =============================================================================

# Création de la SparkSession en mode Standalone avec connexion native à HDFS
session_spark = SparkSession.builder \
    .appName("Indicateurs_Entrepot_Ecommerce") \
    .master("spark://spark-master:7077") \
    .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000") \
    .config("spark.sql.shuffle.partitions", "4") \
    .getOrCreate()

# Réduction du niveau de logs pour n'afficher que les erreurs critiques
session_spark.sparkContext.setLogLevel("WARN")

print("=" * 65)
print("  DÉMARRAGE DU JOB SPARK — Indicateurs Entrepôt E-Commerce")
print("=" * 65)
print(f"  Spark version : {session_spark.version}")
print(f"  Master        : {session_spark.sparkContext.master}")
print("=" * 65)

# =============================================================================
# SECTION 2 : Définition du schéma de données (typage strict)
# L'inférence automatique de schéma (inferSchema=True) est INTERDITE car :
#   - Elle nécessite un double scan du fichier (lent sur de gros volumes)
#   - Elle peut produire des types incorrects sur des données ambiguës
#   - Elle n'est pas reproductible entre les runs
# =============================================================================

schema_commandes = StructType([
    # Identifiant unique de la commande (ex: C202606120001)
    StructField("id_commande",   StringType(),  nullable=False),
    # Date de la commande au format YYYY-MM-DD
    StructField("date",          DateType(),    nullable=False),
    # Identifiant du client (ex: CL0042)
    StructField("client_id",     StringType(),  nullable=True),
    # Nom du produit commandé
    StructField("produit",       StringType(),  nullable=True),
    # Catégorie du produit (Electronique, Culture, Mobilier, Maison)
    StructField("categorie",     StringType(),  nullable=True),
    # Nombre d'unités commandées (entier strict)
    StructField("quantite",      IntegerType(), nullable=False),
    # Prix unitaire du produit (nombre flottant à 2 décimales)
    StructField("prix_unitaire", DoubleType(),  nullable=False),
    # Entrepôt de traitement de la commande
    StructField("entrepot",      StringType(),  nullable=False),
])

print("\n[ÉTAPE 1/4] Schéma de données défini avec typage strict.")
print("  → 8 colonnes typées explicitement (pas d'inférence automatique).")

# =============================================================================
# SECTION 3 : Lecture globale des fichiers CSV depuis HDFS
# Le motif générique (wildcard) permet de lire les 3 fichiers journaliers
# en un seul appel, créant un DataFrame unifié et partitionné automatiquement.
# =============================================================================

# Chemin HDFS avec motif générique pour lire tous les fichiers journaliers
chemin_hdfs_brutes = "hdfs://namenode:9000/donnees/brutes/commandes/commandes_*.csv"

print(f"\n[ÉTAPE 2/4] Lecture des données brutes depuis HDFS...")
print(f"  → Chemin source : {chemin_hdfs_brutes}")

df_commandes = session_spark.read \
    .format("csv") \
    .schema(schema_commandes) \
    .option("header", "true") \
    .option("encoding", "utf-8") \
    .option("dateFormat", "yyyy-MM-dd") \
    .load(chemin_hdfs_brutes)

# Affichage du nombre de partitions et du nombre total de lignes
nombre_partitions = df_commandes.rdd.getNumPartitions()
nombre_lignes = df_commandes.count()

print(f"  → {nombre_lignes} lignes chargées depuis HDFS.")
print(f"  → DataFrame réparti sur {nombre_partitions} partition(s) Spark.")

# Aperçu du schéma chargé pour validation
print("\n  Aperçu du schéma chargé :")
df_commandes.printSchema()

# Aperçu des 5 premières lignes pour contrôle visuel
print("  Aperçu des 5 premières lignes :")
df_commandes.show(5, truncate=False)

# =============================================================================
# SECTION 4 : Calculs et agrégations métier
# Regroupement par entrepôt ET par date pour des indicateurs journaliers.
#
# Indicateurs calculés (noms en français conformément aux exigences) :
#   ┌─────────────────────────┬────────────────────────────────────────┐
#   │ chiffre_affaires_total  │ Σ(quantite × prix_unitaire), arrondi 2 │
#   │ nombre_commandes        │ COUNT(DISTINCT id_commande)             │
#   │ panier_moyen            │ CA_total / nombre_commandes, arrondi 2  │
#   └─────────────────────────┴────────────────────────────────────────┘
# =============================================================================

print("\n[ÉTAPE 3/4] Calcul des indicateurs métier par entrepôt et par date...")

df_indicateurs = df_commandes.groupBy("entrepot", "date") \
    .agg(
        # Chiffre d'affaires total : somme des revenus (quantité × prix unitaire) par groupe
        F.round(
            F.sum(F.col("quantite") * F.col("prix_unitaire")),
            2
        ).alias("chiffre_affaires_total"),

        # Nombre de commandes uniques : évite de compter les éventuels doublons
        F.countDistinct("id_commande").alias("nombre_commandes"),
    ) \
    .withColumn(
        # Panier moyen : chiffre d'affaires total divisé par le nombre de commandes uniques
        # Calcul effectué après l'agrégation pour éviter les divisions en cours de groupBy
        "panier_moyen",
        F.round(F.col("chiffre_affaires_total") / F.col("nombre_commandes"), 2)
    ) \
    .orderBy("entrepot", "date")  # Tri pour faciliter la lecture des résultats

print("  → Agrégations calculées : chiffre_affaires_total, nombre_commandes, panier_moyen.")

# Affichage complet du résultat dans les logs pour validation
print("\n  Résultats des indicateurs calculés :")
df_indicateurs.show(truncate=False)

# =============================================================================
# SECTION 5 : Écriture des résultats en format Parquet dans HDFS
# Le format Parquet est choisi car :
#   - Stockage en colonnes (optimisé pour les requêtes analytiques)
#   - Compression native (Snappy par défaut, réduit l'espace de 70-90%)
#   - Lecture partielle possible (projection pushdown)
#   - Préserve les types de données Spark nativement
#
# Le mode "overwrite" permet la réexécution idempotente du job.
# =============================================================================

# Chemin HDFS de destination pour la "zone d'or" (données prêtes pour analyse)
chemin_hdfs_zone_or = "hdfs://namenode:9000/donnees/zone_or/indicateurs_entrepot"

print(f"\n[ÉTAPE 4/4] Écriture des résultats au format Parquet dans HDFS...")
print(f"  → Chemin destination : {chemin_hdfs_zone_or}")
print(f"  → Mode d'écriture : overwrite (écrasement si fichiers existants)")

df_indicateurs.write \
    .mode("overwrite") \
    .format("parquet") \
    .option("compression", "snappy") \
    .save(chemin_hdfs_zone_or)

print("  → Fichiers Parquet écrits avec succès dans HDFS.")

# =============================================================================
# SECTION 6 : Validation post-écriture (relecture Parquet)
# Relecture des fichiers Parquet depuis HDFS pour confirmer l'intégrité
# des données persistées. Cette validation est essentielle en production.
# =============================================================================

print("\n[VALIDATION] Relecture des fichiers Parquet depuis HDFS pour confirmation...")
df_validation = session_spark.read.format("parquet").load(chemin_hdfs_zone_or)

nombre_lignes_validation = df_validation.count()
print(f"  → {nombre_lignes_validation} lignes lues depuis les fichiers Parquet.")

print("\n  Données de la zone d'or (lecture Parquet) :")
df_validation.show(truncate=False)
df_validation.printSchema()

# =============================================================================
# SECTION 7 : Fermeture propre de la session Spark
# Libère les ressources allouées par les Workers et le Master.
# =============================================================================

print("\n" + "=" * 65)
print("  JOB SPARK TERMINÉ AVEC SUCCÈS")
print(f"  Résultats disponibles dans : {chemin_hdfs_zone_or}")
print("=" * 65)

# Arrêt propre de la SparkSession pour libérer les ressources cluster
session_spark.stop()
