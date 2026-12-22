"""
Phase 2 : Analyse Structurée avec Spark DataFrames & Spark SQL (SmartShop Analytics)
------------------------------------------------------------------------------------
Fonctionnalités implémentées :
1. Chargement des tables CSV de la base e-commerce avec schémas typés.
2. Sauvegarde de la base analytique en format Parquet (avec partitionnement).
3. Enregistrement en vues SQL temporaires (Spark SQL).
4. Calcul des KPI métier via DataFrames API et Spark SQL :
   - KPI globaux (CA réalisé, nb commandes, panier moyen, taux d'annulation)
   - Chiffre d'affaires par catégorie de produits
   - Chiffre d'affaires par ville et pays
   - Évolution mensuelle du chiffre d'affaires
   - Top 10 des produits les plus vendus avec leur note moyenne
   - Top 10 des clients les plus fidèles
   - Window Function : Top 3 des meilleurs produits par catégorie
5. Export des résultats KPI en Parquet dans data/processed/kpis/.
"""

import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RAW_DIR = os.path.join(BASE_DIR, "data", "raw")
PARQUET_DIR = os.path.join(BASE_DIR, "data", "processed", "parquet")
KPI_DIR = os.path.join(BASE_DIR, "data", "processed", "kpis")


def main():
    spark = (
        SparkSession.builder
        .appName("SmartShop-Phase2-DataFrames-SQL")
        .master("local[*]")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    print("=" * 75)
    print("PHASE 2 : DATAFRAMES, BASE ANALYTIQUE PARQUET & SPARK SQL")
    print("=" * 75)

    # ------------------------------------------------------------------
    # 1. Chargement des CSV bruts
    # ------------------------------------------------------------------
    clients_df = (
        spark.read.option("header", True).option("inferSchema", True)
        .csv(os.path.join(RAW_DIR, "clients.csv"))
        .withColumn("date_inscription", F.to_date("date_inscription"))
    )
    produits_df = (
        spark.read.option("header", True).option("inferSchema", True)
        .csv(os.path.join(RAW_DIR, "produits.csv"))
    )
    commandes_df = (
        spark.read.option("header", True).option("inferSchema", True)
        .csv(os.path.join(RAW_DIR, "commandes.csv"))
        .withColumn("date_commande", F.to_timestamp("date_commande"))
        .withColumn("annee_mois", F.date_format("date_commande", "yyyy-MM"))
    )
    lignes_df = (
        spark.read.option("header", True).option("inferSchema", True)
        .csv(os.path.join(RAW_DIR, "lignes_commande.csv"))
        .withColumn("sous_total", F.round(F.col("quantite") * F.col("prix_applique"), 2))
    )
    avis_df = (
        spark.read.option("header", True).option("inferSchema", True)
        .csv(os.path.join(RAW_DIR, "avis_clients.csv"))
        .withColumn("date_avis", F.to_date("date_avis"))
    )

    # ------------------------------------------------------------------
    # 2. Création de la base analytique en format Parquet (optimisation)
    # ------------------------------------------------------------------
    os.makedirs(PARQUET_DIR, exist_ok=True)
    clients_df.write.mode("overwrite").parquet(os.path.join(PARQUET_DIR, "clients"))
    produits_df.write.mode("overwrite").parquet(os.path.join(PARQUET_DIR, "produits"))
    # Partitionnement par statut pour accélérer les requêtes filtrées sur les commandes valides
    commandes_df.write.mode("overwrite").partitionBy("statut").parquet(os.path.join(PARQUET_DIR, "commandes"))
    lignes_df.write.mode("overwrite").parquet(os.path.join(PARQUET_DIR, "lignes_commande"))
    avis_df.write.mode("overwrite").parquet(os.path.join(PARQUET_DIR, "avis_clients"))
    print(f"\nBase analytique Parquet sauvegardée dans : {PARQUET_DIR}")

    # Relecture depuis Parquet et création des vues Spark SQL
    spark.read.parquet(os.path.join(PARQUET_DIR, "clients")).createOrReplaceTempView("clients")
    spark.read.parquet(os.path.join(PARQUET_DIR, "produits")).createOrReplaceTempView("produits")
    spark.read.parquet(os.path.join(PARQUET_DIR, "commandes")).createOrReplaceTempView("commandes")
    spark.read.parquet(os.path.join(PARQUET_DIR, "lignes_commande")).createOrReplaceTempView("lignes_commande")
    spark.read.parquet(os.path.join(PARQUET_DIR, "avis_clients")).createOrReplaceTempView("avis_clients")

    # ------------------------------------------------------------------
    # 3. KPI 1 : Indicateurs globaux & taux d'annulation (Spark SQL)
    # ------------------------------------------------------------------
    print("\n[KPI 1] Synthèse globale des commandes (Spark SQL)")
    kpi_global = spark.sql("""
        SELECT
            COUNT(*) AS nb_total_commandes,
            SUM(CASE WHEN statut != 'annulee' THEN 1 ELSE 0 END) AS nb_commandes_valides,
            ROUND(SUM(CASE WHEN statut != 'annulee' THEN montant_total ELSE 0 END), 2) AS ca_total_dh,
            ROUND(AVG(CASE WHEN statut != 'annulee' THEN montant_total END), 2) AS panier_moyen_dh,
            ROUND(100.0 * SUM(CASE WHEN statut = 'annulee' THEN 1 ELSE 0 END) / COUNT(*), 2) AS taux_annulation_pct
        FROM commandes
    """)
    kpi_global.show(truncate=False)

    # ------------------------------------------------------------------
    # 4. KPI 2 : Chiffre d'affaires par catégorie (Spark SQL)
    # ------------------------------------------------------------------
    print("[KPI 2] Chiffre d'affaires par catégorie de produits (Spark SQL)")
    ca_categorie = spark.sql("""
        SELECT
            p.categorie,
            COUNT(DISTINCT c.id_commande) AS nb_commandes,
            SUM(l.quantite) AS quantite_vendue,
            ROUND(SUM(l.sous_total), 2) AS ca_categorie_dh
        FROM lignes_commande l
        JOIN commandes c ON l.id_commande = c.id_commande
        JOIN produits p ON l.id_produit = p.id_produit
        WHERE c.statut != 'annulee'
        GROUP BY p.categorie
        ORDER BY ca_categorie_dh DESC
    """)
    ca_categorie.show(truncate=False)

    # ------------------------------------------------------------------
    # 5. KPI 3 : Chiffre d'affaires par ville et pays (DataFrame API)
    # ------------------------------------------------------------------
    print("[KPI 3] Chiffre d'affaires par ville et pays (DataFrame API)")
    ca_ville = (
        commandes_df
        .filter(F.col("statut") != "annulee")
        .join(clients_df, on="id_client", how="inner")
        .groupBy("pays", "ville")
        .agg(
            F.count("id_commande").alias("nb_commandes"),
            F.round(F.sum("montant_total"), 2).alias("ca_total_dh"),
            F.round(F.avg("montant_total"), 2).alias("panier_moyen_dh"),
        )
        .orderBy(F.desc("ca_total_dh"))
    )
    ca_ville.show(truncate=False)

    # ------------------------------------------------------------------
    # 6. KPI 4 : Évolution mensuelle du CA (Spark SQL)
    # ------------------------------------------------------------------
    print("[KPI 4] Évolution mensuelle du chiffre d'affaires (12 derniers mois)")
    ca_mensuel = spark.sql("""
        SELECT
            annee_mois,
            COUNT(*) AS nb_commandes,
            ROUND(SUM(montant_total), 2) AS ca_mensuel_dh
        FROM commandes
        WHERE statut != 'annulee'
        GROUP BY annee_mois
        ORDER BY annee_mois DESC
        LIMIT 12
    """)
    ca_mensuel.show(truncate=False)

    # ------------------------------------------------------------------
    # 7. KPI 5 : Top 10 produits les plus vendus + note moyenne (Spark SQL)
    # ------------------------------------------------------------------
    print("[KPI 5] Top 10 produits par chiffre d'affaires avec note moyenne")
    top_produits = spark.sql("""
        WITH notes_prod AS (
            SELECT id_produit, ROUND(AVG(note), 2) AS note_moyenne, COUNT(*) AS nb_avis
            FROM avis_clients
            GROUP BY id_produit
        )
        SELECT
            p.id_produit,
            p.nom_produit,
            p.categorie,
            SUM(l.quantite) AS qte_vendue,
            ROUND(SUM(l.sous_total), 2) AS ca_produit_dh,
            COALESCE(n.note_moyenne, 0.0) AS note_moyenne,
            COALESCE(n.nb_avis, 0) AS nb_avis
        FROM lignes_commande l
        JOIN commandes c ON l.id_commande = c.id_commande
        JOIN produits p ON l.id_produit = p.id_produit
        LEFT JOIN notes_prod n ON p.id_produit = n.id_produit
        WHERE c.statut != 'annulee'
        GROUP BY p.id_produit, p.nom_produit, p.categorie, n.note_moyenne, n.nb_avis
        ORDER BY ca_produit_dh DESC
        LIMIT 10
    """)
    top_produits.show(truncate=False)

    # ------------------------------------------------------------------
    # 8. KPI 6 : Top 10 clients les plus fidèles (Spark SQL)
    # ------------------------------------------------------------------
    print("[KPI 6] Top 10 des clients les plus fidèles")
    top_clients = spark.sql("""
        SELECT
            cl.id_client,
            cl.nom,
            cl.ville,
            COUNT(c.id_commande) AS nb_commandes,
            ROUND(SUM(c.montant_total), 2) AS total_depense_dh
        FROM commandes c
        JOIN clients cl ON c.id_client = cl.id_client
        WHERE c.statut != 'annulee'
        GROUP BY cl.id_client, cl.nom, cl.ville
        ORDER BY total_depense_dh DESC
        LIMIT 10
    """)
    top_clients.show(truncate=False)

    # ------------------------------------------------------------------
    # 9. KPI 7 : Window Function — Top 3 produits par catégorie
    # ------------------------------------------------------------------
    print("[KPI 7] Top 3 des meilleurs produits par catégorie (Window Function)")
    ventes_par_produit = (
        lignes_df
        .join(commandes_df.filter(F.col("statut") != "annulee"), on="id_commande")
        .join(produits_df, on="id_produit")
        .groupBy("categorie", "id_produit", "nom_produit")
        .agg(
            F.sum("quantite").alias("qte_vendue"),
            F.round(F.sum("sous_total"), 2).alias("ca_produit_dh"),
        )
    )
    window_cat = Window.partitionBy("categorie").orderBy(F.desc("ca_produit_dh"))
    top3_par_categorie = (
        ventes_par_produit
        .withColumn("rang", F.dense_rank().over(window_cat))
        .filter(F.col("rang") <= 3)
        .orderBy("categorie", "rang")
    )
    top3_par_categorie.show(20, truncate=False)

    # ------------------------------------------------------------------
    # 10. Export des KPI principaux en Parquet
    # ------------------------------------------------------------------
    os.makedirs(KPI_DIR, exist_ok=True)
    ca_categorie.write.mode("overwrite").parquet(os.path.join(KPI_DIR, "ca_categorie"))
    ca_ville.write.mode("overwrite").parquet(os.path.join(KPI_DIR, "ca_ville"))
    top_produits.write.mode("overwrite").parquet(os.path.join(KPI_DIR, "top_produits"))
    top3_par_categorie.write.mode("overwrite").parquet(os.path.join(KPI_DIR, "top3_par_categorie"))
    print(f"KPIs enregistrés en Parquet dans : {KPI_DIR}")

    spark.stop()


if __name__ == "__main__":
    main()
