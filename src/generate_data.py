"""
Générateur de la base de données E-Commerce (SmartShop Analytics).
Génère des fichiers CSV réalistes + un fichier de logs bruts (avec anomalies
et doublons volontaires pour démontrer le nettoyage en Phase 1 RDD).
Aucune bibliothèque externe requise.
"""

import csv
import os
import random
from datetime import datetime, timedelta

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RAW_DIR = os.path.join(BASE_DIR, "data", "raw")
os.makedirs(RAW_DIR, exist_ok=True)

random.seed(42)

PRENOMS = [
    "Youssef", "Salma", "Amine", "Kenza", "Mehdi", "Hiba", "Omar", "Ines",
    "Hamza", "Nour", "Karim", "Lina", "Saad", "Rania", "Tarik", "Meryem",
    "Anas", "Chaimae", "Walid", "Aya", "Adam", "Sara", "Bilal", "Zineb",
]
NOMS = [
    "Benali", "El Idrissi", "Tazi", "Berrada", "Alaoui", "Chraibi", "Fassi",
    "Mansouri", "Bennani", "Kettani", "Lahlou", "Sefrioui", "Zouhair", "Rami",
    "Amrani", "Bouzid", "Haddad", "Naciri", "Ouazzani", "Tahiri",
]
VILLES_PAYS = [
    ("Casablanca", "Maroc"),
    ("Rabat", "Maroc"),
    ("Marrakech", "Maroc"),
    ("Tanger", "Maroc"),
    ("Fes", "Maroc"),
    ("Agadir", "Maroc"),
    ("Meknes", "Maroc"),
    ("Oujda", "Maroc"),
    ("Paris", "France"),
    ("Lyon", "France"),
]

CATEGORIES_PRODUITS = {
    "Informatique": [
        ("PC Portable Pro 15", 8900.0), ("Clavier Mecanique RGB", 650.0),
        ("Souris Sans Fil Ergonomique", 320.0), ("Ecran 27 Pouces 4K", 3400.0),
        ("Disque SSD NVMe 1To", 950.0), ("Casque Gaming Surround", 780.0),
        ("Webcam Full HD", 450.0), ("Hub USB-C 7-en-1", 290.0),
        ("Tablette Graphique", 1200.0), ("Support PC Aluminium", 240.0),
    ],
    "Telephonie": [
        ("Smartphone X14 128Go", 6200.0), ("Smartphone Nova 256Go", 4500.0),
        ("Ecouteurs Bluetooth ANC", 1100.0), ("Chargeur Rapide 65W", 280.0),
        ("Batterie Externe 20000mAh", 390.0), ("Montre Connectee Fit", 1450.0),
        ("Coque Silicone Renforcee", 120.0), ("Verre Trempe HD", 80.0),
        ("Support Voiture Magnetique", 150.0), ("Cable USB-C Tresse 2m", 95.0),
    ],
    "Maison & Cuisine": [
        ("Machine a Cafe Expresso", 2300.0), ("Air Fryer 5L Digital", 1250.0),
        ("Aspirateur Robot Smart", 3100.0), ("Mixeur Plongeant Pro", 480.0),
        ("Bouilloire Electrique Inox", 310.0), ("Lampe LED Tactile", 220.0),
        ("Purificateur d'Air", 1850.0), ("Balance de Cuisine Digitale", 160.0),
        ("Fer a Repasser Vapeur", 520.0), ("Set Couteaux Chef 6pcs", 430.0),
    ],
    "Mode & Accessoires": [
        ("Sac a Dos Urbain Impermeable", 490.0), ("Montre Classique Cuir", 850.0),
        ("Lunettes de Soleil Polarisees", 360.0), ("Baskets Running Confort", 790.0),
        ("Veste Legere Coupe-Vent", 640.0), ("Portefeuille Cuir RFID", 270.0),
        ("Casquette Sport", 140.0), ("Ceinture Cuir Veritable", 210.0),
        ("Valise Cabine Rigide", 920.0), ("Echarpe Laine Douce", 190.0),
    ],
    "Sport & Loisirs": [
        ("Tapis de Yoga Antiderapant", 230.0), ("Halteres Reglables 20kg", 680.0),
        ("Gourde Isotherme 1L", 175.0), ("Corde a Sauter Compteur", 110.0),
        ("Ballon de Football Pro", 260.0), ("Sac de Sport 45L", 340.0),
        ("Raquette de Padel Carbone", 1350.0), ("Gants de Musculation", 130.0),
        ("Velo d'Appartement Pliable", 2900.0), ("Bande Elastique Resistance", 145.0),
    ],
}

STATUTS_COMMANDE = ["livree", "livree", "livree", "livree", "en_cours", "expediee", "annulee"]


def random_date(start: datetime, end: datetime) -> datetime:
    delta = end - start
    return start + timedelta(seconds=random.randint(0, int(delta.total_seconds())))


def generate_clients(n_clients: int = 500):
    clients = []
    start = datetime(2023, 1, 1)
    end = datetime(2025, 12, 31)
    for i in range(1, n_clients + 1):
        ville, pays = random.choice(VILLES_PAYS)
        clients.append({
            "id_client": i,
            "nom": f"{random.choice(PRENOMS)} {random.choice(NOMS)}",
            "ville": ville,
            "pays": pays,
            "date_inscription": random_date(start, end).strftime("%Y-%m-%d"),
        })
    path = os.path.join(RAW_DIR, "clients.csv")
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=["id_client", "nom", "ville", "pays", "date_inscription"])
        writer.writeheader()
        writer.writerows(clients)
    return clients


def generate_produits():
    produits = []
    pid = 1
    for cat, items in CATEGORIES_PRODUITS.items():
        for nom, prix in items:
            produits.append({
                "id_produit": pid,
                "nom_produit": nom,
                "categorie": cat,
                "prix_unitaire": prix,
                "stock_disponible": random.randint(5, 250),
            })
            pid += 1
    path = os.path.join(RAW_DIR, "produits.csv")
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=["id_produit", "nom_produit", "categorie", "prix_unitaire", "stock_disponible"],
        )
        writer.writeheader()
        writer.writerows(produits)
    return produits


def generate_commandes_et_lignes(clients, produits, n_commandes: int = 5000):
    commandes = []
    lignes = []
    start = datetime(2025, 1, 1)
    end = datetime(2026, 11, 30)

    # Biais réaliste : certains produits sont plus populaires
    poids_produits = [random.uniform(0.5, 5.0) for _ in produits]

    for cid in range(1, n_commandes + 1):
        client = random.choice(clients)
        date_cmd = random_date(start, end)
        statut = random.choice(STATUTS_COMMANDE)
        nb_articles = random.choices([1, 2, 3, 4], weights=[45, 30, 17, 8])[0]
        selected_products = random.choices(produits, weights=poids_produits, k=nb_articles)

        # Eviter les doublons de produit dans une même commande
        seen = set()
        montant_total = 0.0
        for prod in selected_products:
            if prod["id_produit"] in seen:
                continue
            seen.add(prod["id_produit"])
            qte = random.choices([1, 2, 3], weights=[75, 18, 7])[0]
            # Petite remise occasionnelle (0% ou 10%)
            remise = 0.9 if random.random() < 0.15 else 1.0
            prix_applique = round(prod["prix_unitaire"] * remise, 2)
            montant_total += prix_applique * qte
            lignes.append({
                "id_commande": cid,
                "id_produit": prod["id_produit"],
                "quantite": qte,
                "prix_applique": prix_applique,
            })

        commandes.append({
            "id_commande": cid,
            "id_client": client["id_client"],
            "date_commande": date_cmd.strftime("%Y-%m-%d %H:%M:%S"),
            "statut": statut,
            "montant_total": round(montant_total, 2),
        })

    with open(os.path.join(RAW_DIR, "commandes.csv"), "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=["id_commande", "id_client", "date_commande", "statut", "montant_total"],
        )
        writer.writeheader()
        writer.writerows(commandes)

    with open(os.path.join(RAW_DIR, "lignes_commande.csv"), "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=["id_commande", "id_produit", "quantite", "prix_applique"],
        )
        writer.writeheader()
        writer.writerows(lignes)

    return commandes, lignes


def generate_avis(clients, produits, n_avis: int = 3000):
    avis = []
    start = datetime(2025, 1, 15)
    end = datetime(2026, 12, 1)
    pairs = set()
    while len(avis) < n_avis:
        c = random.choice(clients)["id_client"]
        p = random.choice(produits)["id_produit"]
        if (c, p) in pairs:
            continue
        pairs.add((c, p))
        note = random.choices([1, 2, 3, 4, 5], weights=[5, 8, 17, 35, 35])[0]
        avis.append({
            "id_client": c,
            "id_produit": p,
            "note": note,
            "date_avis": random_date(start, end).strftime("%Y-%m-%d"),
        })
    with open(os.path.join(RAW_DIR, "avis_clients.csv"), "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=["id_client", "id_produit", "note", "date_avis"])
        writer.writeheader()
        writer.writerows(avis)
    return avis


def generate_logs_clics(clients, produits, n_events: int = 25000):
    """
    Génère des logs texte bruts au format:
        timestamp|id_client|id_produit|action
    Inclut volontairement ~5% de lignes corrompues et ~3% de doublons
    pour valider le nettoyage distribué en Phase 1 (RDD).
    """
    start = datetime(2026, 1, 1)
    end = datetime(2026, 12, 1)
    actions = ["view", "add_to_cart", "purchase"]
    weights = [70, 20, 10]

    lines = []
    for _ in range(n_events):
        r = random.random()
        if r < 0.015:
            # Ligne vide ou commentaire
            lines.append("")
            continue
        elif r < 0.035:
            # Champs manquants ou mal formés
            lines.append("CORRUPTED_LOG_ENTRY|NULL|???")
            continue
        elif r < 0.05:
            # Action inconnue ou ID invalide
            ts = random_date(start, end).strftime("%Y-%m-%d %H:%M:%S")
            lines.append(f"{ts}|abc|9999|unknown_action")
            continue

        ts = random_date(start, end).strftime("%Y-%m-%d %H:%M:%S")
        c = random.choice(clients)["id_client"]
        p = random.choice(produits)["id_produit"]
        act = random.choices(actions, weights=weights)[0]
        line = f"{ts}|{c}|{p}|{act}"
        lines.append(line)

        # Ajouter ~3% de doublons exacts
        if random.random() < 0.03:
            lines.append(line)

    path = os.path.join(RAW_DIR, "logs_clics.log")
    with open(path, "w", encoding="utf-8") as f:
        for line in lines:
            f.write(line + "\n")
    return len(lines)


def main():
    print("Génération de la base de données E-Commerce dans:", RAW_DIR)
    clients = generate_clients(500)
    produits = generate_produits()
    commandes, lignes = generate_commandes_et_lignes(clients, produits, 5000)
    avis = generate_avis(clients, produits, 3000)
    nb_logs = generate_logs_clics(clients, produits, 25000)

    print(f"  - clients.csv          : {len(clients)} lignes")
    print(f"  - produits.csv         : {len(produits)} lignes")
    print(f"  - commandes.csv        : {len(commandes)} lignes")
    print(f"  - lignes_commande.csv  : {len(lignes)} lignes")
    print(f"  - avis_clients.csv     : {len(avis)} lignes")
    print(f"  - logs_clics.log       : {nb_logs} lignes (incluant anomalies et doublons)")
    print("Génération terminée avec succès !")


if __name__ == "__main__":
    main()
