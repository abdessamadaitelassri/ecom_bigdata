"""
Phase 3 — Producteur de flux temps réel (SmartShop Analytics)
-------------------------------------------------------------
Simule un flux continu d'événements e-commerce (clics et achats)
en déposant des fichiers JSON dans data/stream_input/ toutes les 2 secondes.

Inclut volontairement :
  - des pics de trafic périodiques sur un produit (pour déclencher l'alerte pic de trafic)
  - des achats groupés sur des produits à faible stock (pour déclencher l'alerte rupture de stock)

Utilisation :
  python3 src/phase3_stream_producer.py              # génère 20 micro-lots (40 secondes)
  python3 src/phase3_stream_producer.py --batches 0  # mode continu (Ctrl+C pour arrêter)
"""

import argparse
import csv
import json
import os
import random
import shutil
import time
from datetime import datetime

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RAW_DIR = os.path.join(BASE_DIR, "data", "raw")
STREAM_INPUT_DIR = os.path.join(BASE_DIR, "data", "stream_input")


def load_produits():
    produits = []
    with open(os.path.join(RAW_DIR, "produits.csv"), newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            produits.append({
                "id_produit": int(row["id_produit"]),
                "nom_produit": row["nom_produit"],
                "prix_unitaire": float(row["prix_unitaire"]),
                "stock_disponible": int(row["stock_disponible"]),
            })
    return produits


def generate_batch(produits, batch_num: int):
    events = []
    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    # 1. Événements normaux (10 à 18 événements par micro-lot)
    for _ in range(random.randint(10, 18)):
        prod = random.choice(produits)
        action = random.choices(["view", "add_to_cart", "purchase"], weights=[55, 25, 20])[0]
        quantite = random.randint(1, 3) if action == "purchase" else 0
        montant = round(prod["prix_unitaire"] * quantite, 2)
        events.append({
            "event_time": now_str,
            "id_client": random.randint(1, 500),
            "id_produit": prod["id_produit"],
            "action": action,
            "quantite": quantite,
            "montant": montant,
        })

    # 2. Tous les 2 lots : simuler un PIC DE TRAFIC sur un produit choisi
    if batch_num % 2 == 0:
        hot_prod = random.choice(produits[:10])
        for _ in range(7):
            events.append({
                "event_time": now_str,
                "id_client": random.randint(1, 500),
                "id_produit": hot_prod["id_produit"],
                "action": "view",
                "quantite": 0,
                "montant": 0.0,
            })

    # 3. Tous les 3 lots : simuler une commande importante sur un produit à faible stock
    if batch_num % 3 == 0:
        low_stock_prods = sorted(produits, key=lambda p: p["stock_disponible"])[:5]
        target = random.choice(low_stock_prods)
        qte = max(2, min(8, target["stock_disponible"]))
        events.append({
            "event_time": now_str,
            "id_client": random.randint(1, 500),
            "id_produit": target["id_produit"],
            "action": "purchase",
            "quantite": qte,
            "montant": round(target["prix_unitaire"] * qte, 2),
        })

    return events


def main():
    parser = argparse.ArgumentParser(description="Producteur de flux JSON e-commerce (Phase 3)")
    parser.add_argument("--batches", type=int, default=20, help="Nombre de micro-lots (0 = infini)")
    parser.add_argument("--interval", type=float, default=2.5, help="Intervalle en secondes entre lots")
    parser.add_argument("--keep-old", action="store_true", help="Ne pas vider data/stream_input au démarrage")
    args = parser.parse_args()

    if not args.keep_old and os.path.exists(STREAM_INPUT_DIR):
        shutil.rmtree(STREAM_INPUT_DIR)
    os.makedirs(STREAM_INPUT_DIR, exist_ok=True)

    produits = load_produits()
    print("=" * 70)
    print("PRODUCTEUR DE FLUX E-COMMERCE (PHASE 3 — SPARK STREAMING)")
    print(f"Dossier cible : {STREAM_INPUT_DIR}")
    print(f"Lots prévus   : {'Infini (Ctrl+C pour arrêter)' if args.batches == 0 else args.batches}")
    print("=" * 70)

    batch_num = 1
    try:
        while args.batches == 0 or batch_num <= args.batches:
            events = generate_batch(produits, batch_num)
            # Écriture atomique via fichier temporaire puis renommage
            tmp_path = os.path.join(STREAM_INPUT_DIR, f".batch_{batch_num:04d}.tmp")
            final_path = os.path.join(STREAM_INPUT_DIR, f"batch_{batch_num:04d}.json")
            with open(tmp_path, "w", encoding="utf-8") as f:
                for ev in events:
                    f.write(json.dumps(ev) + "\n")
            os.rename(tmp_path, final_path)

            nb_achats = sum(1 for e in events if e["action"] == "purchase")
            ca_lot = sum(e["montant"] for e in events)
            print(f"[Lot #{batch_num:03d}] {len(events)} événements envoyés ({nb_achats} achats | {ca_lot:.2f} DH)")
            batch_num += 1
            time.sleep(args.interval)
    except KeyboardInterrupt:
        print("\nArrêt du producteur de flux demandé par l'utilisateur.")

    print("Producteur terminé.")


if __name__ == "__main__":
    main()
