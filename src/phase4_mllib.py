"""
Phase 4 : Intelligence Prédictive avec Spark MLlib (SmartShop Analytics)
------------------------------------------------------------------------
Fonctionnalités implémentées :
1. SF4.1 — Système de recommandation de produits (ALS - Alternating Least Squares) :
   - Entraînement sur la table avis_clients (split 80/20).
   - Évaluation des performances (RMSE & MAE).
   - Génération des Top-5 produits recommandés pour chaque client (enrichis avec nom/catégorie).
2. SF4.2 — Segmentation clientèle RFM (Pipeline VectorAssembler + StandardScaler + K-Means) :
   - Calcul des indicateurs RFM (Récence, Fréquence, Montant) par client.
   - Clustering K-Means (k=4) évalué par le score de Silhouette.
   - Profilage métier des segments (VIP, Fidèles, Occasionnels, À risque).
3. Export des résultats en Parquet dans data/processed/mllib/.
"""

import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml import Pipeline
from pyspark.ml.recommendation import ALS
from pyspark.ml.clustering import KMeans
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.evaluation import RegressionEvaluator, ClusteringEvaluator

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PARQUET_DIR = os.path.join(BASE_DIR, "data", "processed", "parquet")
RAW_DIR = os.path.join(BASE_DIR, "data", "raw")
MLLIB_OUT_DIR = os.path.join(BASE_DIR, "data", "processed", "mllib")


def load_table(spark: SparkSession, name: str):
    parquet_path = os.path.join(PARQUET_DIR, name)
    if os.path.exists(parquet_path):
        return spark.read.parquet(parquet_path)
    return spark.read.option("header", True).option("inferSchema", True).csv(
        os.path.join(RAW_DIR, f"{name}.csv")
    )


def run_als_recommendation(spark: SparkSession, avis_df, produits_df, clients_df):
    print("\n" + "-" * 75)
    print("[SF4.1] SYSTÈME DE RECOMMANDATION DE PRODUITS (ALS — MLlib)")
    print("-" * 75)

    ratings_df = (
        avis_df
        .select(
            F.col("id_client").cast("int"),
            F.col("id_produit").cast("int"),
            F.col("note").cast("float"),
        )
        .na.drop()
        .cache()
    )

    train_df, test_df = ratings_df.randomSplit([0.8, 0.2], seed=42)

    als = ALS(
        maxIter=10,
        regParam=0.1,
        rank=10,
        userCol="id_client",
        itemCol="id_produit",
        ratingCol="note",
        coldStartStrategy="drop",
        nonnegative=True,
        seed=42,
    )
    model = als.fit(train_df)

    predictions = model.transform(test_df)
    rmse_eval = RegressionEvaluator(metricName="rmse", labelCol="note", predictionCol="prediction")
    mae_eval = RegressionEvaluator(metricName="mae", labelCol="note", predictionCol="prediction")

    rmse = rmse_eval.evaluate(predictions)
    mae = mae_eval.evaluate(predictions)
    print(f"  - Évaluation sur le jeu de test ({test_df.count()} avis) :")
    print(f"      * RMSE (Root Mean Squared Error) : {rmse:.4f}")
    print(f"      * MAE  (Mean Absolute Error)     : {mae:.4f}")

    # Génération des Top-5 recommandations pour chaque client
    user_recs = model.recommendForAllUsers(5)

    recs_exploded = (
        user_recs
        .select("id_client", F.explode("recommendations").alias("rec"))
        .select(
            "id_client",
            F.col("rec.id_produit").alias("id_produit"),
            F.round(F.col("rec.rating"), 2).alias("score_predit"),
        )
        .join(clients_df.select("id_client", F.col("nom").alias("nom_client")), on="id_client", how="left")
        .join(produits_df.select("id_produit", "nom_produit", "categorie", "prix_unitaire"), on="id_produit", how="left")
        .orderBy("id_client", F.desc("score_predit"))
    )

    print("\n  - Exemple de recommandations personnalisées (Clients 1 à 3) :")
    recs_exploded.filter(F.col("id_client").isin([1, 2, 3])).show(15, truncate=False)

    out_path = os.path.join(MLLIB_OUT_DIR, "recommandations_als")
    recs_exploded.write.mode("overwrite").parquet(out_path)
    print(f"  - Recommandations sauvegardées dans : {out_path}")

    ratings_df.unpersist()


def run_rfm_kmeans(spark: SparkSession, commandes_df, clients_df):
    print("\n" + "-" * 75)
    print("[SF4.2] SEGMENTATION CLIENTÈLE RFM (K-MEANS — MLlib)")
    print("-" * 75)

    valid_orders = commandes_df.filter(F.col("statut") != "annulee").withColumn(
        "date_commande", F.to_timestamp("date_commande")
    )

    # Date de référence = date de la dernière commande du dataset
    max_date = valid_orders.agg(F.max("date_commande")).collect()[0][0]

    rfm_df = (
        valid_orders
        .groupBy("id_client")
        .agg(
            F.datediff(F.lit(max_date), F.max("date_commande")).alias("recence_jours"),
            F.count("id_commande").alias("frequence"),
            F.round(F.sum("montant_total"), 2).alias("montant_total"),
        )
        .na.drop()
        .cache()
    )

    # Pipeline MLlib : Assemblage -> Normalisation -> K-Means (k=4)
    assembler = VectorAssembler(
        inputCols=["recence_jours", "frequence", "montant_total"],
        outputCol="raw_features",
    )
    scaler = StandardScaler(
        inputCol="raw_features",
        outputCol="features",
        withStd=True,
        withMean=True,
    )
    kmeans = KMeans(k=4, seed=42, featuresCol="features", predictionCol="cluster")

    pipeline = Pipeline(stages=[assembler, scaler, kmeans])
    model = pipeline.fit(rfm_df)
    clustered_df = model.transform(rfm_df)

    # Score de Silhouette
    evaluator = ClusteringEvaluator(
        featuresCol="features",
        predictionCol="cluster",
        metricName="silhouette",
    )
    silhouette = evaluator.evaluate(clustered_df)
    print(f"  - Score de Silhouette (k=4) : {silhouette:.4f}")

    # Synthèse des clusters
    summary_df = (
        clustered_df
        .groupBy("cluster")
        .agg(
            F.count("*").alias("nb_clients"),
            F.round(F.avg("recence_jours"), 1).alias("recence_moy_j"),
            F.round(F.avg("frequence"), 2).alias("frequence_moy"),
            F.round(F.avg("montant_total"), 2).alias("montant_moy_dh"),
        )
        .orderBy(F.desc("montant_moy_dh"))
    )

    # Attribution automatique d'un label métier selon le montant moyen décroissant
    ordered_clusters = [row["cluster"] for row in summary_df.collect()]
    labels_metier = ["VIP", "Clients Fideles", "Clients Reguliers", "Clients a Risque"]
    mapping_expr = F.create_map(
        *[x for pair in zip(ordered_clusters, labels_metier) for x in (F.lit(pair[0]), F.lit(pair[1]))]
    )

    summary_labeled = summary_df.withColumn("segment", mapping_expr[F.col("cluster")])
    print("\n  - Profil des segments clients (RFM) :")
    summary_labeled.select(
        "cluster", "segment", "nb_clients", "recence_moy_j", "frequence_moy", "montant_moy_dh"
    ).show(truncate=False)

    final_segments = (
        clustered_df
        .withColumn("segment", mapping_expr[F.col("cluster")])
        .join(clients_df.select("id_client", "nom", "ville"), on="id_client", how="left")
        .select("id_client", "nom", "ville", "recence_jours", "frequence", "montant_total", "cluster", "segment")
    )

    out_path = os.path.join(MLLIB_OUT_DIR, "segments_clients_rfm")
    final_segments.write.mode("overwrite").parquet(out_path)
    print(f"  - Segments clients sauvegardés dans : {out_path}")

    rfm_df.unpersist()


def main():
    os.makedirs(MLLIB_OUT_DIR, exist_ok=True)
    spark = (
        SparkSession.builder
        .appName("SmartShop-Phase4-MLlib")
        .master("local[*]")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    print("=" * 75)
    print("PHASE 4 : MACHINE LEARNING AVEC SPARK MLLIB (ALS & K-MEANS RFM)")
    print("=" * 75)

    clients_df = load_table(spark, "clients")
    produits_df = load_table(spark, "produits")
    commandes_df = load_table(spark, "commandes")
    avis_df = load_table(spark, "avis_clients")

    run_als_recommendation(spark, avis_df, produits_df, clients_df)
    run_rfm_kmeans(spark, commandes_df, clients_df)

    spark.stop()


if __name__ == "__main__":
    main()
