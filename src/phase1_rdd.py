"""
Phase 1 : Traitement bas niveau avec Spark RDD (SmartShop Analytics)
--------------------------------------------------------------------
Fonctionnalités implémentées :
1. Lecture distribuée du fichier de logs bruts (logs_clics.log) en RDD.
2. Nettoyage : filtrage des lignes vides, mal formées ou actions invalides.
3. Déduplication distribuée (distinct) et mise en cache (cache).
4. Agrégations RDD (map, reduceByKey, sortBy) :
   - Répartition globale des actions (view, add_to_cart, purchase)
   - Entonnoir de conversion par produit (vues, ajouts panier, achats, taux de conversion)
   - Top 10 des produits les plus consultés et meilleur taux de conversion
5. Sauvegarde des logs nettoyés dans data/processed/logs_clics_clean.
"""

import os
import shutil
from pyspark.sql import SparkSession

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RAW_LOGS_PATH = os.path.join(BASE_DIR, "data", "raw", "logs_clics.log")
CLEAN_LOGS_OUT = os.path.join(BASE_DIR, "data", "processed", "logs_clics_clean")

VALID_ACTIONS = {"view", "add_to_cart", "purchase"}


def parse_log_line(line: str):
    """
    Parse une ligne brute 'timestamp|id_client|id_produit|action'.
    Retourne un tuple (timestamp, id_client, id_produit, action) ou None si invalide.
    """
    if not line or not line.strip():
        return None
    parts = line.strip().split("|")
    if len(parts) != 4:
        return None
    timestamp, client_str, produit_str, action = parts
    if action not in VALID_ACTIONS:
        return None
    try:
        id_client = int(client_str)
        id_produit = int(produit_str)
        if id_client <= 0 or id_produit <= 0:
            return None
    except ValueError:
        return None
    return (timestamp, id_client, id_produit, action)


def main():
    spark = (
        SparkSession.builder
        .appName("SmartShop-Phase1-RDD")
        .master("local[*]")
        .getOrCreate()
    )
    sc = spark.sparkContext
    sc.setLogLevel("WARN")

    print("=" * 70)
    print("PHASE 1 : TRAITEMENT DES LOGS DE CLICS AVEC SPARK RDD")
    print("=" * 70)

    # 1. Chargement brut
    raw_rdd = sc.textFile(RAW_LOGS_PATH)
    total_raw = raw_rdd.count()

    # 2. Parsing & filtrage des lignes corrompues
    valid_rdd = raw_rdd.map(parse_log_line).filter(lambda record: record is not None)
    total_valid = valid_rdd.count()

    # 3. Déduplication & mise en cache pour réutilisation efficace
    clean_rdd = valid_rdd.distinct().cache()
    total_clean = clean_rdd.count()

    print(f"\n[Qualité des données]")
    print(f"  - Lignes brutes lues       : {total_raw}")
    print(f"  - Lignes valides           : {total_valid} ({total_raw - total_valid} corrompues supprimées)")
    print(f"  - Lignes après dédoublon.  : {total_clean} ({total_valid - total_clean} doublons supprimés)")

    # 4. Comptage global des actions avec reduceByKey
    action_counts = (
        clean_rdd
        .map(lambda rec: (rec[3], 1))
        .reduceByKey(lambda a, b: a + b)
        .sortBy(lambda x: x[1], ascending=False)
        .collect()
    )
    print("\n[Répartition globale des événements]")
    for action, count in action_counts:
        print(f"  - {action:<15} : {count}")

    # 5. Entonnoir de conversion par produit : (id_produit, (views, carts, purchases))
    def to_funnel_tuple(rec):
        id_produit = rec[2]
        action = rec[3]
        return (
            id_produit,
            (
                1 if action == "view" else 0,
                1 if action == "add_to_cart" else 0,
                1 if action == "purchase" else 0,
            ),
        )

    funnel_rdd = (
        clean_rdd
        .map(to_funnel_tuple)
        .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1], a[2] + b[2]))
        .map(lambda kv: (
            kv[0],
            kv[1][0],
            kv[1][1],
            kv[1][2],
            round((kv[1][2] / kv[1][0]) * 100, 2) if kv[1][0] > 0 else 0.0,
        ))
        .cache()
    )

    top_viewed = funnel_rdd.sortBy(lambda x: x[1], ascending=False).take(10)
    print("\n[Top 10 des produits les plus consultés (RDD)]")
    print(f"  {'ID Produit':<12} {'Vues':<8} {'Paniers':<10} {'Achats':<8} {'Conversion (%)':<15}")
    for pid, views, carts, purchases, conv in top_viewed:
        print(f"  {pid:<12} {views:<8} {carts:<10} {purchases:<8} {conv:<15.2f}")

    top_conversion = (
        funnel_rdd
        .filter(lambda x: x[1] >= 50)  # au moins 50 vues pour être significatif
        .sortBy(lambda x: x[4], ascending=False)
        .take(10)
    )
    print("\n[Top 10 des produits par taux de conversion (min. 50 vues)]")
    print(f"  {'ID Produit':<12} {'Vues':<8} {'Paniers':<10} {'Achats':<8} {'Conversion (%)':<15}")
    for pid, views, carts, purchases, conv in top_conversion:
        print(f"  {pid:<12} {views:<8} {carts:<10} {purchases:<8} {conv:<15.2f}")

    # 6. Sauvegarde des logs nettoyés au format texte (réutilisable par les phases suivantes)
    if os.path.exists(CLEAN_LOGS_OUT):
        shutil.rmtree(CLEAN_LOGS_OUT)
    clean_rdd.map(lambda r: f"{r[0]},{r[1]},{r[2]},{r[3]}").coalesce(1).saveAsTextFile(CLEAN_LOGS_OUT)
    print(f"\nLogs nettoyés enregistrés dans : {CLEAN_LOGS_OUT}")

    spark.stop()


if __name__ == "__main__":
    main()
