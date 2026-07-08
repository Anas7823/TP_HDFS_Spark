# =============================================================================
# simulateur_commandes.py
# Projet : Entrepôt Résilient (HDFS & Apache Spark) — TP 3
# Description : Génère 3 fichiers CSV de commandes e-commerce fictives,
#               un par jour (12, 13 et 14 juin 2026), avec 1000 lignes chacun.
#               Ces fichiers sont produits sur la machine HÔTE et constituent
#               les données brutes qui seront ingérées dans HDFS.
# Exécution   : python simulateur_commandes.py
# Sorties     : commandes_2026-06-12.csv, commandes_2026-06-13.csv,
#               commandes_2026-06-14.csv
# =============================================================================

import csv
import random

# Graine aléatoire fixée pour garantir la reproductibilité des données générées
random.seed(7)

# Catalogue de produits : clé = nom du produit, valeur = (catégorie, prix_min, prix_max)
produits = {
    "Casque audio": ("Electronique", 45, 120),
    "Livre": ("Culture", 8, 25),
    "Chaise bureau": ("Mobilier", 60, 250),
    "Plante verte": ("Maison", 12, 40),
    "Console jeux": ("Electronique", 200, 450),
}

# Liste des entrepôts de traitement des commandes
entrepots = ["Entrepot Nord", "Entrepot Sud", "Entrepot Est"]

# Dates pour lesquelles les fichiers journaliers seront générés
dates = ["2026-06-12", "2026-06-13", "2026-06-14"]

# Boucle de génération : un fichier CSV par journée de commandes
for date in dates:
    lignes = []  # Réinitialisation des lignes pour chaque nouveau fichier

    # Génération de 1000 commandes fictives pour la journée courante
    for i in range(1, 1001):
        # Sélection aléatoire d'un produit parmi le catalogue
        produit = random.choice(list(produits.keys()))
        categorie, prix_min, prix_max = produits[produit]

        # Génération d'une quantité commandée entre 1 et 5 articles
        quantite = random.randint(1, 5)

        # Prix unitaire aléatoire dans la plage tarifaire du produit (arrondi à 2 décimales)
        prix_unitaire = round(random.uniform(prix_min, prix_max), 2)

        # Sélection de l'entrepôt selon une distribution pondérée (Nord dominant)
        # Entrepôt Nord : 50%, Entrepôt Sud : 30%, Entrepôt Est : 20%
        entrepot = random.choices(entrepots, weights=[0.5, 0.3, 0.2])[0]

        # Construction de l'identifiant unique de commande (ex: C202606120001)
        id_commande = f"C{date.replace('-', '')}{i:04d}"

        # Identifiant client aléatoire sur 4 chiffres (pool de 400 clients)
        client_id = f"CL{random.randint(1, 400):04d}"

        lignes.append([
            id_commande,
            date,
            client_id,
            produit,
            categorie,
            quantite,
            prix_unitaire,
            entrepot
        ])

    # Écriture du fichier CSV pour la date courante
    nom_fichier = f"commandes_{date}.csv"
    with open(nom_fichier, "w", newline="", encoding="utf-8") as fichier_csv:
        writer = csv.writer(fichier_csv)
        # En-tête du fichier CSV
        writer.writerow([
            "id_commande",
            "date",
            "client_id",
            "produit",
            "categorie",
            "quantite",
            "prix_unitaire",
            "entrepot"
        ])
        # Écriture de toutes les lignes de commandes
        writer.writerows(lignes)

    print(u"  [OK] Fichier '{}' genere avec {} commandes.".format(nom_fichier, len(lignes)))

print("\nTous les fichiers CSV ont été générés avec succès sur l'hôte.")
print("Prochaine étape : exécutez './importer_hdfs.sh' pour ingérer les données dans HDFS.")
