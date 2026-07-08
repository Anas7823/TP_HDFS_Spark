# Entrepôt Résilient — HDFS & Apache Spark : TP 3

> **Plateforme :** Architecture Big Data Distribuée sous Docker  
> **Objectif :** Déployer un pipeline de données tolérant aux pannes avec HDFS (réplication ×3) et Apache Spark (calculs distribués), puis valider la résilience par simulation de panne matérielle.

---

## Table des matières

1. [Vue d'ensemble de l'architecture](#1-vue-densemble-de-larchitecture)
2. [Prérequis et installation](#2-prérequis-et-installation)
3. [Démarrage du cluster](#3-démarrage-du-cluster)
4. [Étape 1 — Ingestion des données dans HDFS](#4-étape-1--ingestion-des-données-dans-hdfs)
5. [Étape 2 — Exécution du job Spark](#5-étape-2--exécution-du-job-spark)
6. [Protocole de test de résilience](#6-protocole-de-test-de-résilience)
   - [6.1 Inspection initiale (hdfs fsck)](#61-inspection-initiale--preuve-de-réplication)
   - [6.2 Simulation de panne](#62-simulation-de-panne-en-cours-de-calcul)
   - [6.3 Analyse post-panne](#63-analyse-post-panne)
   - [6.4 Explication théorique](#64-explication-théorique--pourquoi-spark-ne-plante-pas)
7. [Interfaces Web de supervision](#7-interfaces-web-de-supervision)
8. [Structure du dépôt](#8-structure-du-dépôt)

---

## 1. Vue d'ensemble de l'architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                     Machine Hôte (Windows/Linux)                │
│   simulateur_commandes.py → commandes_*.csv                     │
│                      │ (importer_hdfs.sh)                       │
└──────────────────────┼──────────────────────────────────────────┘
                       │ docker cp + hdfs dfs -put
                       ▼
┌─────────────────────────────────────────────────────────────────┐
│               CLUSTER HDFS — Réseau : reseau_big_data           │
│                                                                 │
│               ┌──────────────────────┐                         │
│               │      namenode        │  port 9870 (UI Web)     │
│               │  (métadonnées HDFS)  │  port 9000 (IPC)        │
│               └──────────┬───────────┘                         │
│           ┌──────────────┼──────────────┐                      │
│           ▼              ▼              ▼                       │
│      [datanode1]    [datanode2]    [datanode3]                  │
│      Réplication ×3 → chaque bloc dupliqué sur les 3 nœuds     │
└──────────────────────────┬──────────────────────────────────────┘
                           │ protocole hdfs://namenode:9000
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│               CLUSTER SPARK — Mode Standalone                   │
│                                                                 │
│               ┌──────────────────────┐                         │
│               │     spark-master     │  port 8080 (UI Web)     │
│               │  (coordinateur jobs) │  port 7077 (Master)     │
│               └──────────┬───────────┘                         │
│               ┌──────────┴──────────┐                          │
│               ▼                     ▼                           │
│         [spark-worker1]       [spark-worker2]                   │
│         2 CPU / 2 Go RAM      2 CPU / 2 Go RAM                  │
└─────────────────────────────────────────────────────────────────┘
```

**Flux de données :**
- **Zone Brute :** `hdfs://namenode:9000/donnees/brutes/commandes/commandes_*.csv`
- **Zone d'Or :** `hdfs://namenode:9000/donnees/zone_or/indicateurs_entrepot/` (Parquet)

---

## 2. Prérequis et installation

### Logiciels requis

| Outil | Version minimale | Utilisation |
|---|---|---|
| Docker Desktop | 24.0+ | Conteneurisation du cluster |
| Docker Compose | 2.0+ (plugin) | Orchestration multi-conteneurs |
| Python 3 | 3.8+ | Génération des données de test |

### Allocation mémoire recommandée pour Docker Desktop

> **⚠️ Important :** Le cluster (6 conteneurs) est gourmand en mémoire.  
> Dans Docker Desktop → Settings → Resources, allouer **au minimum 6 Go de RAM**.

---

## 3. Démarrage du cluster

### Lancement de l'ensemble des services

```bash
# Démarrage de tous les conteneurs en mode détaché (arrière-plan)
docker compose up -d

# Vérification du statut de tous les conteneurs
docker compose ps
```

### Attendre la disponibilité du NameNode

Le NameNode nécessite ~30 secondes pour sortir du Safe Mode initial au premier démarrage. Vérifiez sa disponibilité :

```bash
# Vérification de la santé du NameNode (doit retourner "Started")
docker exec namenode hdfs dfsadmin -report
```

### Arrêt propre du cluster

```bash
# Arrêt de tous les services (les volumes sont préservés)
docker compose down

# Arrêt ET suppression des volumes (repart de zéro)
docker compose down -v
```

---

## 4. Étape 1 — Ingestion des données dans HDFS

Le script `importer_hdfs.sh` automatise l'intégralité du pipeline d'ingestion.

```bash
# Rendre le script exécutable
chmod +x importer_hdfs.sh

# Lancer le pipeline complet (génération CSV + ingestion HDFS)
bash importer_hdfs.sh
```

**Ce script exécute les étapes suivantes :**
1. Génère les 3 fichiers CSV via `simulateur_commandes.py`
2. Crée le dossier `/donnees/brutes/commandes/` dans HDFS
3. Copie chaque CSV dans le conteneur `namenode` (`docker cp`)
4. Injecte chaque CSV dans HDFS (`hdfs dfs -put`)
5. **Supprime immédiatement** chaque fichier temporaire du conteneur (contrainte de non-transit)

**Pour ingérer manuellement un fichier individuel :**

```bash
# Copier le fichier vers le conteneur
docker cp commandes_2026-06-12.csv namenode:/tmp/

# Injecter dans HDFS
docker exec namenode hdfs dfs -put /tmp/commandes_2026-06-12.csv \
    /donnees/brutes/commandes/

# Supprimer le fichier temporaire du conteneur
docker exec namenode rm -f /tmp/commandes_2026-06-12.csv
```

---

## 5. Étape 2 — Exécution du job Spark

### Copie du script PySpark dans le conteneur Spark Master

> **Note :** L'image `bde2020/spark-master` n'expose pas `/spark/bin/` dans le `$PATH` et ne crée pas `/opt/spark-apps/` par défaut. Ces deux étapes sont donc nécessaires au premier lancement.

```bash
# Créer le répertoire d'accueil des scripts dans le conteneur
docker exec spark-master mkdir -p /opt/spark-apps

# Copier le script de traitement dans le conteneur Spark Master
docker cp traitement_indicateurs.py spark-master:/opt/spark-apps/traitement_indicateurs.py
```

### Soumission du job au cluster Spark

> **Note :** `spark-submit` doit être appelé avec son chemin absolu `/spark/bin/spark-submit`. La variable `PYSPARK_PYTHON=python3` est obligatoire car l'image utilise Python 2.7 par défaut, alors que le script requiert Python 3.

```bash
# Linux / macOS
docker exec -e PYSPARK_PYTHON=python3 spark-master \
    /spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    /opt/spark-apps/traitement_indicateurs.py

# Windows PowerShell
docker exec -e PYSPARK_PYTHON=python3 spark-master /spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark-apps/traitement_indicateurs.py
```

### Vérification des résultats dans HDFS

```bash
# Lister les fichiers Parquet générés dans la zone d'or
docker exec namenode hdfs dfs -ls /donnees/zone_or/indicateurs_entrepot/

# Afficher le contenu des fichiers Parquet (via PySpark shell)
docker exec -it spark-master pyspark --master spark://spark-master:7077
```

---

## 6. Protocole de test de résilience

Cette section documente la procédure complète de simulation de panne sur le cluster HDFS, avec les commandes à exécuter et l'analyse attendue des résultats.

---

### 6.1 Inspection initiale — Preuve de réplication

Avant de simuler la panne, vérifier que les blocs HDFS sont correctement répliqués sur les 3 DataNodes avec le facteur de réplication cible (3).

#### Commande d'inspection

```bash
docker exec namenode hdfs fsck /donnees/brutes/commandes/ \
    -files -blocks -locations
```

#### Sortie attendue (extrait représentatif)

```
Connecting to namenode via http://namenode:9870/fsck?...
FSCK started by root (auth:SIMPLE) from /172.x.x.x ...

/donnees/brutes/commandes/commandes_2026-06-12.csv:
  Status: HEALTHY
  Number of blocks:   1
  Total size:         82345 B
  Replication factor: 3
  Block 0: blk_1073741825_1001
    Replica 1:   datanode1 (172.20.0.3)  [LIVE]
    Replica 2:   datanode2 (172.20.0.4)  [LIVE]
    Replica 3:   datanode3 (172.20.0.5)  [LIVE]

...

FSCK ended at [timestamp].
The filesystem under path '/donnees/brutes/commandes/' is HEALTHY
```

**Ce qu'il faut vérifier :**
- Chaque fichier affiche **3 réplicats**
- Les 3 adresses de DataNodes apparaissent (`datanode1`, `datanode2`, `datanode3`)
- Le statut global est `HEALTHY`

---

### 6.2 Simulation de panne en cours de calcul

#### Procédure recommandée

**Terminal 1 — Lancement du job Spark :**

```bash
# Soumettre le job Spark (il tournera pendant la simulation de panne)
# Linux / macOS
docker exec -e PYSPARK_PYTHON=python3 spark-master \
    /spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    /opt/spark-apps/traitement_indicateurs.py

# Windows PowerShell
docker exec -e PYSPARK_PYTHON=python3 spark-master /spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark-apps/traitement_indicateurs.py
```

**Terminal 2 — Arrêt brutal du DataNode 3 (simultanément) :**

```bash
# Simulation de panne matérielle : arrêt immédiat du DataNode 3
# Le flag "stop" (sans --timeout 0) simule une coupure réseau/électrique
docker compose stop datanode3
```

#### Comportement attendu du job Spark

Le job Spark dans le Terminal 1 **continue et se termine avec succès**, malgré la panne du DataNode 3.

**Analyse des logs Spark attendus :**

```
WARN BlockManager: Block input-0-0 could not be found on datanode3
INFO BlockManager: Block input-0-0 fetched from datanode1 (replica)
INFO DAGScheduler: Stage 0 (csv at NativeMethodAccessorImpl.java:0) finished in X.XXX s
...
JOB SPARK TERMINÉ AVEC SUCCÈS
```

---

### 6.3 Analyse post-panne

Après l'arrêt de `datanode3`, ré-exécuter `hdfs fsck` pour observer l'état dégradé du cluster.

```bash
# Inspection de l'état du système de fichiers après panne
docker exec namenode hdfs fsck /donnees/brutes/commandes/ \
    -files -blocks -locations
```

#### Sortie attendue en état dégradé

```
/donnees/brutes/commandes/commandes_2026-06-12.csv:
  Status: HEALTHY
  Number of blocks:   1
  Total size:         82345 B
  Replication factor: 3  (actual replication: 2)
  Block 0: blk_1073741825_1001
    Replica 1:   datanode1 (172.20.0.3)  [LIVE]
    Replica 2:   datanode2 (172.20.0.4)  [LIVE]
    [datanode3 : DEAD / NON CONTACTABLE]

...

FSCK ended at [timestamp].
Status: HEALTHY (with under-replicated blocks)
  Under-replicated blocks: 3
  Missing blocks:          0
```

**Interprétation :**
- `Under-replicated blocks: 3` → Les 3 fichiers ont perdu 1 réplicat sur 3
- `Missing blocks: 0` → **Aucune donnée n'est perdue.** Les blocs restent lisibles
- Le statut général reste `HEALTHY` car les données sont accessibles

**Restauration du DataNode 3 :**

```bash
# Redémarrage du DataNode 3 (HDFS re-réplique automatiquement les blocs manquants)
docker compose start datanode3

# Vérification de la re-réplication (peut prendre 1-2 minutes)
docker exec namenode hdfs fsck /donnees/brutes/commandes/ -files -blocks -locations
```

---

### 6.4 Explication théorique — Pourquoi Spark ne plante pas ?

Le succès du job Spark lors d'une panne de `datanode3` repose sur **deux mécanismes combinés** de HDFS et Spark :

#### Mécanisme 1 : La réplication HDFS (facteur 3)

Avec un facteur de réplication de 3, **chaque bloc de données est stocké sur 3 DataNodes distincts**. Lorsque `datanode3` tombe, les blocs qu'il hébergeait restent accessibles sur `datanode1` et `datanode2`. Du point de vue du NameNode, les données ne sont **ni perdues, ni corrompues** — elles sont simplement sous-répliquées.

```
Avant la panne :              Après l'arrêt de datanode3 :
  Bloc A → [DN1, DN2, DN3]      Bloc A → [DN1, DN2, ~~DN3~~]
  Bloc B → [DN1, DN2, DN3]      Bloc B → [DN1, DN2, ~~DN3~~]
  Status : HEALTHY              Status : UNDER-REPLICATED (mais lisible)
```

#### Mécanisme 2 : La bascule transparente de Spark (Fault Tolerance)

Lorsqu'un Worker Spark tente de lire un bloc depuis `datanode3` et échoue (timeout réseau), le planificateur Spark (`DAGScheduler`) déclenche automatiquement les actions suivantes :

1. **Détection de l'échec** : L'exception `BlockNotFoundException` est interceptée au niveau du `BlockManager`.
2. **Consultation du NameNode** : Spark interroge le NameNode HDFS pour obtenir la liste des réplicats disponibles du bloc manquant.
3. **Re-planification de la tâche** : La tâche échouée est automatiquement re-soumise au Worker, qui la relance sur un réplicat disponible (`datanode1` ou `datanode2`).
4. **Continuité du pipeline** : Les autres tâches parallèles continuent sans interruption pendant la re-planification.

Ce mécanisme est rendu possible grâce au paradigme **RDD (Resilient Distributed Dataset)** — le "R" de RDD signifie précisément "Résilient", c'est-à-dire capable de se reconstruire automatiquement depuis ses données sources en cas de perte partielle.

```
          Spark DAGScheduler
               │
               ▼
  Tâche T1 : Lire Bloc A depuis datanode3
               │ ← ÉCHEC (conteneur arrêté)
               ▼
  Re-planification automatique
               │
               ▼
  Tâche T1 (retry) : Lire Bloc A depuis datanode1
               │ ← SUCCÈS
               ▼
  Job Spark complété avec succès ✓
```

**Conclusion :** La combinaison HDFS (réplication physique des données) + Spark (re-planification logique des tâches) constitue un système de stockage et de traitement **doublement tolérant aux pannes**, sans aucune intervention humaine requise.

---

## 7. Interfaces Web de supervision

| Interface | URL | Utilisation |
|---|---|---|
| HDFS NameNode UI | http://localhost:9870 | État du cluster HDFS, blocs, DataNodes |
| Spark Master UI | http://localhost:8080 | Jobs en cours, Workers actifs, ressources |
| Spark Worker 1 | http://localhost:8081 | Tâches en cours sur le Worker 1 |
| Spark Worker 2 | http://localhost:8082 | Tâches en cours sur le Worker 2 |

---

## 8. Structure du dépôt

```
TP_HDFS_Spark/
├── docker-compose.yml          # Infrastructure complète (HDFS + Spark)
├── simulateur_commandes.py     # Générateur de données CSV (3 × 1000 lignes)
├── importer_hdfs.sh            # Pipeline d'ingestion automatisé vers HDFS
├── traitement_indicateurs.py   # Job PySpark (typage strict + agrégations Parquet)
├── README.md                   # Ce fichier — Documentation et protocoles
└── cahier_des_charges_hdfs_spark.md   # Spécifications techniques du TP
```

### Description des fichiers générés lors de l'exécution

```
TP_HDFS_Spark/                             (Machine hôte — temporaires)
├── commandes_2026-06-12.csv               → Supprimés après ingestion HDFS
├── commandes_2026-06-13.csv
└── commandes_2026-06-14.csv

HDFS (hdfs://namenode:9000/)
├── /donnees/brutes/commandes/             Zone de landing brute
│   ├── commandes_2026-06-12.csv
│   ├── commandes_2026-06-13.csv
│   └── commandes_2026-06-14.csv
└── /donnees/zone_or/indicateurs_entrepot/ Zone d'or — résultats analytiques
    └── part-00000-*.snappy.parquet        Fichiers Parquet compressés (Snappy)
```

---

