"""
Phase 5 : Analyse de Graphe avec Spark GraphX / GraphFrames (SmartShop Analytics)
---------------------------------------------------------------------------------
Fonctionnalités implémentées :
1. SF5.1 — Construction du graphe de co-achats :
   - Sommets (Vertices) : les produits du catalogue (id, nom_produit, categorie, prix_unitaire).
   - Arêtes (Edges)     : paires de produits achetés ensemble dans une même commande valide,
                          pondérées par la fréquence de co-achat (poids).
   - Top 10 des paires de produits les plus fréquemment achetés ensemble.
2. SF5.2 — Produits pivots (PageRank) :
   - Identification des produits phares entraînant le plus d'achats associés.
3. SF5.3 — Communautés & Packs promotionnels (Connected Components + Triangle Counting) :
   - Détection des groupes de produits liés (connectedComponents) et des trios de produits
     fortement interconnectés (triangleCount) pour suggérer des bundles marketing.
4. Export des résultats en Parquet dans data/processed/graphx/.

Prérequis :
  pip install graphframes
  (Spark télécharge automatiquement le JAR graphframes:0.8.3-spark3.5-s_2.12 au 1er lancement)
"""

import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

try:
    from graphframes import GraphFrame
except ImportError as exc:
    raise ImportError(
        "Le package Python 'graphframes' n'est pas installé. "
        "Exécutez : pip install graphframes"
    ) from exc

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PARQUET_DIR = os.path.join(BASE_DIR, "data", "processed", "parquet")
RAW_DIR = os.path.join(BASE_DIR, "data", "raw")
GRAPH_OUT_DIR = os.path.join(BASE_DIR, "data", "processed", "graphx")
CHECKPOINT_DIR = os.path.join(BASE_DIR, "data", "checkpoints", "phase5_graph")

MIN_COACHATS = 4  # Seuil minimum de co-achats pour créer une arête significative


def load_table(spark: SparkSession, name: str):
    parquet_path = os.path.join(PARQUET_DIR, name)
    if os.path.exists(parquet_path):
        return spark.read.parquet(parquet_path)
    return spark.read.option("header", True).option("inferSchema", True).csv(
        os.path.join(RAW_DIR, f"{name}.csv")
    )


def main():
    os.makedirs(GRAPH_OUT_DIR, exist_ok=True)
    os.makedirs(CHECKPOINT_DIR, exist_ok=True)

    spark = (
        SparkSession.builder
        .appName("SmartShop-Phase5-GraphX-GraphFrames")
        .master("local[*]")
        .config("spark.jars.packages", "graphframes:graphframes:0.8.3-spark3.5-s_2.12")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    spark.sparkContext.setCheckpointDir(CHECKPOINT_DIR)

    print("=" * 75)
    print("PHASE 5 : ANALYSE DE CO-ACHATS AVEC SPARK GRAPHX / GRAPHFRAMES")
    print("=" * 75)

    produits_df = load_table(spark, "produits")
    commandes_df = load_table(spark, "commandes")
    lignes_df = load_table(spark, "lignes_commande")

    # ------------------------------------------------------------------
    # SF5.1 — Construction des sommets (Vertices) et arêtes (Edges)
    # ------------------------------------------------------------------
    vertices = (
        produits_df
        .select(
            F.col("id_produit").alias("id"),
            "nom_produit",
            "categorie",
            "prix_unitaire",
        )
        .cache()
    )

    # Ne garder que les lignes appartenant à des commandes non annulées
    lignes_valides = (
        lignes_df
        .join(
            commandes_df.filter(F.col("statut") != "annulee").select("id_commande"),
            on="id_commande",
            how="inner",
        )
        .select("id_commande", "id_produit")
        .distinct()
    )

    # Auto-jointure sur id_commande pour trouver les paires de produits co-achetés
    paires_raw = (
        lignes_valides.alias("a")
        .join(
            lignes_valides.alias("b"),
            (F.col("a.id_commande") == F.col("b.id_commande"))
            & (F.col("a.id_produit") != F.col("b.id_produit")),
        )
        .groupBy(
            F.col("a.id_produit").alias("src"),
            F.col("b.id_produit").alias("dst"),
        )
        .agg(F.count("*").alias("poids"))
        .filter(F.col("poids") >= MIN_COACHATS)
        .cache()
    )

    # Création du GraphFrame (s'appuie sur Spark GraphX sous le capot)
    g = GraphFrame(vertices, paires_raw)

    nb_sommets = g.vertices.count()
    nb_aretes_uniques = paires_raw.filter(F.col("src") < F.col("dst")).count()
    print(f"\n[SF5.1] Graphe de co-achats construit (seuil >= {MIN_COACHATS} co-achats) :")
    print(f"  - Nombre de sommets (produits)     : {nb_sommets}")
    print(f"  - Nombre de paires liées (arêtes)  : {nb_aretes_uniques}")

    # Top 10 des paires de produits les plus souvent achetés ensemble
    top_paires = (
        paires_raw
        .filter(F.col("src") < F.col("dst"))
        .join(
            produits_df.select(F.col("id_produit").alias("src"), F.col("nom_produit").alias("produit_1")),
            on="src",
        )
        .join(
            produits_df.select(F.col("id_produit").alias("dst"), F.col("nom_produit").alias("produit_2")),
            on="dst",
        )
        .select("src", "produit_1", "dst", "produit_2", F.col("poids").alias("nb_co_achats"))
        .orderBy(F.desc("nb_co_achats"))
    )
    print("\n[Top 10 des paires de produits achetés ensemble]")
    top_paires.show(10, truncate=False)

    # ------------------------------------------------------------------
    # SF5.2 — Produits pivots via PageRank
    # ------------------------------------------------------------------
    print("[SF5.2] Top 10 des produits pivots (PageRank — GraphX)")
    pr_results = g.pageRank(resetProbability=0.15, maxIter=10)
    pagerank_df = (
        pr_results.vertices
        .select(
            F.col("id").alias("id_produit"),
            "nom_produit",
            "categorie",
            F.round("pagerank", 4).alias("score_pagerank"),
        )
        .orderBy(F.desc("score_pagerank"))
    )
    pagerank_df.show(10, truncate=False)

    # ------------------------------------------------------------------
    # SF5.3 — Communautés (Connected Components) & Trios (Triangle Count)
    # ------------------------------------------------------------------
    print("[SF5.3] Détection des communautés de produits (Connected Components)")
    cc_df = g.connectedComponents()
    cc_summary = (
        cc_df
        .groupBy("component")
        .agg(
            F.count("*").alias("nb_produits"),
            F.collect_list("nom_produit").alias("exemples_produits"),
        )
        .orderBy(F.desc("nb_produits"))
    )
    cc_summary.select(
        "component",
        "nb_produits",
        F.slice("exemples_produits", 1, 4).alias("apercu_produits"),
    ).show(10, truncate=False)

    print("[SF5.3 Bonus] Produits les plus impliqués dans des packs de 3 (Triangle Counting)")
    triangles_df = (
        g.triangleCount()
        .select(
            F.col("id").alias("id_produit"),
            "nom_produit",
            "categorie",
            F.col("count").alias("nb_triangles"),
        )
        .orderBy(F.desc("nb_triangles"))
    )
    triangles_df.show(10, truncate=False)

    # ------------------------------------------------------------------
    # Sauvegarde des résultats en Parquet
    # ------------------------------------------------------------------
    top_paires.write.mode("overwrite").parquet(os.path.join(GRAPH_OUT_DIR, "co_achats_paires"))
    pagerank_df.write.mode("overwrite").parquet(os.path.join(GRAPH_OUT_DIR, "pagerank_produits"))
    cc_df.write.mode("overwrite").parquet(os.path.join(GRAPH_OUT_DIR, "communautes_produits"))
    triangles_df.write.mode("overwrite").parquet(os.path.join(GRAPH_OUT_DIR, "triangles_produits"))
    print(f"Résultats GraphX/GraphFrames enregistrés dans : {GRAPH_OUT_DIR}")

    vertices.unpersist()
    paires_raw.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
