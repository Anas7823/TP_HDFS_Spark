#!/usr/bin/env bash
# =============================================================================
# importer_hdfs.sh
# Projet : Entrepôt Résilient (HDFS & Apache Spark) — TP 3
# Description : Script Bash d'automatisation du pipeline d'ingestion des
#               fichiers CSV de commandes vers le système de fichiers HDFS.
#
# Pipeline d'ingestion en 4 étapes :
#   1. Génération des CSV sur l'hôte (via simulateur_commandes.py)
#   2. Création de la structure de dossiers dans HDFS
#   3. Copie temporaire des CSV dans le conteneur NameNode (docker cp)
#   4. Injection dans HDFS + suppression immédiate des fichiers temporaires
#
# Contrainte de non-transit : Les fichiers ne sont JAMAIS stockés de façon
# persistante sur le disque local du conteneur. Ils sont supprimés dès que
# l'injection dans HDFS est confirmée.
#
# Prérequis :
#   - Docker et Docker Compose installés
#   - Le cluster HDFS démarré (docker compose up -d namenode datanode1 datanode2 datanode3)
#   - Python 3 disponible sur la machine hôte
#
# Exécution : bash importer_hdfs.sh
# =============================================================================

# --- Configuration -----------------------------------------------------------
# Nom du conteneur NameNode (doit correspondre au docker-compose.yml)
CONTENEUR_NAMENODE="namenode"

# Chemin HDFS de destination pour les fichiers bruts de commandes
CHEMIN_HDFS_DESTINATION="/donnees/brutes/commandes"

# Répertoire temporaire sur le disque local du conteneur (sera nettoyé)
REPERTOIRE_TEMP_CONTENEUR="/tmp/import_hdfs"

# Couleurs pour les messages de statut dans le terminal
VERT='\033[0;32m'
ROUGE='\033[0;31m'
JAUNE='\033[1;33m'
BLEU='\033[0;34m'
RESET='\033[0m'

# --- Fonctions utilitaires ---------------------------------------------------

# Affiche un message d'information horodaté
afficher_info() {
    echo -e "${BLEU}[INFO]${RESET} $(date '+%H:%M:%S') — $1"
}

# Affiche un message de succès
afficher_succes() {
    echo -e "${VERT}[OK]${RESET}   $(date '+%H:%M:%S') — $1"
}

# Affiche un message d'erreur et quitte le script
afficher_erreur() {
    echo -e "${ROUGE}[ERREUR]${RESET} $(date '+%H:%M:%S') — $1" >&2
    exit 1
}

# Affiche un message d'avertissement
afficher_avertissement() {
    echo -e "${JAUNE}[AVERT]${RESET} $(date '+%H:%M:%S') — $1"
}

# =============================================================================
# ÉTAPE 0 : Vérifications préliminaires
# =============================================================================
echo ""
echo "============================================================"
echo "  PIPELINE D'INGESTION HDFS — TP Entrepôt Résilient"
echo "============================================================"
echo ""

# Vérification que Docker est accessible
afficher_info "Vérification de la disponibilité de Docker..."
if ! docker info > /dev/null 2>&1; then
    afficher_erreur "Docker n'est pas accessible. Assurez-vous que Docker Desktop est démarré."
fi
afficher_succes "Docker est opérationnel."

# Vérification que le conteneur NameNode est en cours d'exécution
afficher_info "Vérification que le conteneur '${CONTENEUR_NAMENODE}' est actif..."
if ! docker ps --format "{{.Names}}" | grep -q "^${CONTENEUR_NAMENODE}$"; then
    afficher_erreur "Le conteneur '${CONTENEUR_NAMENODE}' n'est pas démarré. Exécutez d'abord : docker compose up -d"
fi
afficher_succes "Conteneur '${CONTENEUR_NAMENODE}' détecté et actif."

# =============================================================================
# ÉTAPE 1 : Génération des fichiers CSV sur la machine hôte
# =============================================================================
echo ""
afficher_info "Étape 1/4 — Génération des fichiers CSV de commandes sur l'hôte..."

# Vérification que Python 3 est disponible
if ! command -v python3 > /dev/null 2>&1 && ! command -v python > /dev/null 2>&1; then
    afficher_erreur "Python n'est pas disponible sur cette machine. Installez Python 3."
fi

# Détermination de la commande Python disponible
CMD_PYTHON="python3"
command -v python3 > /dev/null 2>&1 || CMD_PYTHON="python"

# Vérification de l'existence du script simulateur
if [ ! -f "simulateur_commandes.py" ]; then
    afficher_erreur "Le script 'simulateur_commandes.py' est introuvable dans le répertoire courant."
fi

# Exécution du simulateur Python
$CMD_PYTHON simulateur_commandes.py
if [ $? -ne 0 ]; then
    afficher_erreur "La génération des fichiers CSV a échoué."
fi

# Vérification de la présence des fichiers générés
FICHIERS_CSV=("commandes_2026-06-12.csv" "commandes_2026-06-13.csv" "commandes_2026-06-14.csv")
for fichier in "${FICHIERS_CSV[@]}"; do
    if [ ! -f "$fichier" ]; then
        afficher_erreur "Fichier attendu manquant après génération : $fichier"
    fi
done
afficher_succes "3 fichiers CSV générés avec succès sur l'hôte."

# =============================================================================
# ÉTAPE 2 : Création de la structure de dossiers dans HDFS
# =============================================================================
echo ""
afficher_info "Étape 2/4 — Création du dossier de destination dans HDFS..."

# Création récursive du chemin HDFS (option -p : pas d'erreur si déjà existant)
docker exec "${CONTENEUR_NAMENODE}" hdfs dfs -mkdir -p "${CHEMIN_HDFS_DESTINATION}"
if [ $? -ne 0 ]; then
    afficher_erreur "Impossible de créer le répertoire HDFS : ${CHEMIN_HDFS_DESTINATION}"
fi
afficher_succes "Répertoire HDFS créé : ${CHEMIN_HDFS_DESTINATION}"

# Création du répertoire temporaire local dans le conteneur
docker exec "${CONTENEUR_NAMENODE}" mkdir -p "${REPERTOIRE_TEMP_CONTENEUR}"

# =============================================================================
# ÉTAPE 3 : Copie des fichiers vers le conteneur et injection dans HDFS
# =============================================================================
echo ""
afficher_info "Étape 3/4 — Transfert et injection des fichiers CSV dans HDFS..."

for fichier in "${FICHIERS_CSV[@]}"; do
    echo ""
    afficher_info "  Traitement du fichier : ${fichier}"

    # Copie du fichier depuis l'hôte vers le répertoire temporaire du conteneur
    afficher_info "  [3a] Copie vers le conteneur (docker cp)..."
    docker cp "${fichier}" "${CONTENEUR_NAMENODE}:${REPERTOIRE_TEMP_CONTENEUR}/${fichier}"
    if [ $? -ne 0 ]; then
        afficher_erreur "Échec du docker cp pour le fichier : ${fichier}"
    fi

    # Injection du fichier du conteneur vers HDFS via la commande hdfs dfs -put
    # L'option -f (force) écrase le fichier s'il existe déjà dans HDFS
    afficher_info "  [3b] Injection dans HDFS via hdfs dfs -put..."
    docker exec "${CONTENEUR_NAMENODE}" hdfs dfs -put -f \
        "${REPERTOIRE_TEMP_CONTENEUR}/${fichier}" \
        "${CHEMIN_HDFS_DESTINATION}/${fichier}"
    if [ $? -ne 0 ]; then
        # Nettoyage du fichier temporaire avant de quitter en cas d'erreur
        docker exec "${CONTENEUR_NAMENODE}" rm -f "${REPERTOIRE_TEMP_CONTENEUR}/${fichier}"
        afficher_erreur "Échec de l'injection HDFS pour le fichier : ${fichier}"
    fi

    # Suppression immédiate du fichier temporaire depuis le disque du conteneur
    # CONTRAINTE DE NON-TRANSIT : aucun fichier ne doit persister localement
    afficher_info "  [3c] Suppression du fichier temporaire du conteneur (contrainte de non-transit)..."
    docker exec "${CONTENEUR_NAMENODE}" rm -f "${REPERTOIRE_TEMP_CONTENEUR}/${fichier}"
    if [ $? -ne 0 ]; then
        afficher_avertissement "Impossible de supprimer le fichier temporaire : ${fichier}"
    fi

    afficher_succes "  Fichier '${fichier}' injecté dans HDFS et nettoyé du conteneur."
done

# Nettoyage du répertoire temporaire dans le conteneur
docker exec "${CONTENEUR_NAMENODE}" rmdir "${REPERTOIRE_TEMP_CONTENEUR}" 2>/dev/null

# =============================================================================
# ÉTAPE 4 : Vérification de l'ingestion et affichage du rapport final
# =============================================================================
echo ""
afficher_info "Étape 4/4 — Vérification de l'ingestion dans HDFS..."

echo ""
echo "--- Contenu du répertoire HDFS ${CHEMIN_HDFS_DESTINATION} ---"
docker exec "${CONTENEUR_NAMENODE}" hdfs dfs -ls "${CHEMIN_HDFS_DESTINATION}"

echo ""
echo "--- Vérification de la réplication des blocs (hdfs fsck) ---"
docker exec "${CONTENEUR_NAMENODE}" hdfs fsck "${CHEMIN_HDFS_DESTINATION}" \
    -files -blocks -locations 2>&1 | head -50

echo ""
echo "============================================================"
afficher_succes "INGESTION HDFS TERMINÉE AVEC SUCCÈS"
echo "  Données disponibles dans : hdfs://namenode:9000${CHEMIN_HDFS_DESTINATION}"
echo "  Prochaine étape : soumettre le job Spark avec traitement_indicateurs.py"
echo "  Commande : docker exec spark-master spark-submit"
echo "             --master spark://spark-master:7077"
echo "             /opt/spark-apps/traitement_indicateurs.py"
echo "============================================================"
echo ""
