"""
Phase 3 : Surveillance Temps Réel avec Spark Structured Streaming (SmartShop Analytics)
---------------------------------------------------------------------------------------
Fonctionnalités implémentées :
1. Ingestion en continu d'un flux de fichiers JSON depuis data/stream_input/
   avec schéma explicite (StructType).
2. Enrichissement temps réel par jointure Stream-Static avec la table produits (Parquet).
3. Agrégations sur fenêtre glissante (window 1 min, slide 30s) avec Watermark :
   - Chiffre d'affaires et nombre d'achats en direct par catégorie.
4. Détection d'anomalies et alertes en temps réel (foreachBatch) :
   - Alerte PIC DE TRAFIC lorsqu'un produit reçoit >= 5 événements dans un micro-lot.
   - Alerte RUPTURE DE STOCK lorsque le stock estimé passe sous le seuil critique (<= 15).
5. Sauvegarde persistante des alertes en Parquet dans data/processed/streaming_alerts/.

Utilisation :
  Terminal 1 : python3 src/phase3_streaming.py
  Terminal 2 : python3 src/phase3_stream_producer.py
"""

import os
import shutil
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
STREAM_INPUT_DIR = os.path.join(BASE_DIR, "data", "stream_input")
PARQUET_PRODUITS = os.path.join(BASE_DIR, "data", "processed", "parquet", "produits")
RAW_PRODUITS = os.path.join(BASE_DIR, "data", "raw", "produits.csv")
ALERTS_OUT_DIR = os.path.join(BASE_DIR, "data", "processed", "streaming_alerts")
CHECKPOINT_BASE = os.path.join(BASE_DIR, "data", "checkpoints", "phase3")

SEUIL_PIC_TRAFIC = 5        # >= 5 événements sur un produit dans un micro-lot
SEUIL_STOCK_CRITIQUE = 15   # alerte si stock estimé <= 15 unités


def main():
    os.makedirs(STREAM_INPUT_DIR, exist_ok=True)
    os.makedirs(ALERTS_OUT_DIR, exist_ok=True)

    # Réinitialiser les checkpoints pour une démo propre à chaque lancement
    if os.path.exists(CHECKPOINT_BASE):
        shutil.rmtree(CHECKPOINT_BASE)

    spark = (
        SparkSession.builder
        .appName("SmartShop-Phase3-Structured-Streaming")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    print("=" * 75)
    print("PHASE 3 : SPARK STRUCTURED STREAMING — MONITORING & ALERTES TEMPS RÉEL")
    print("=" * 75)
    print(f"Écoute du flux JSON dans : {STREAM_INPUT_DIR}")
    print("Lancez `python3 src/phase3_stream_producer.py` dans un second terminal.")
    print("Appuyez sur Ctrl+C pour arrêter le streaming.\n")

    # 1. Chargement de la table statique produits (jointure Stream-Static)
    if os.path.exists(PARQUET_PRODUITS):
        produits_df = spark.read.parquet(PARQUET_PRODUITS).cache()
    else:
        produits_df = (
            spark.read.option("header", True).option("inferSchema", True)
            .csv(RAW_PRODUITS)
            .cache()
        )

    # 2. Schéma explicite du flux entrant
    event_schema = StructType([
        StructField("event_time", TimestampType(), True),
        StructField("id_client", IntegerType(), True),
        StructField("id_produit", IntegerType(), True),
        StructField("action", StringType(), True),
        StructField("quantite", IntegerType(), True),
        StructField("montant", DoubleType(), True),
    ])

    # 3. Lecture du flux JSON (Structured Streaming)
    raw_stream = (
        spark.readStream
        .schema(event_schema)
        .option("maxFilesPerTrigger", 2)
        .json(STREAM_INPUT_DIR)
    )

    # Enrichissement par jointure Stream-Static avec produits
    enriched_stream = (
        raw_stream
        .join(produits_df, on="id_produit", how="inner")
        .withWatermark("event_time", "2 minutes")
    )

    # ------------------------------------------------------------------
    # Requête Streaming 1 : CA & achats par fenêtre glissante (1 min / 30s)
    # ------------------------------------------------------------------
    ventes_fenetre = (
        enriched_stream
        .filter(F.col("action") == "purchase")
        .groupBy(
            F.window(F.col("event_time"), "1 minute", "30 seconds"),
            F.col("categorie"),
        )
        .agg(
            F.count("*").alias("nb_achats"),
            F.sum("quantite").alias("qte_vendue"),
            F.round(F.sum("montant"), 2).alias("ca_fenetre_dh"),
        )
        .select(
            F.date_format(F.col("window.start"), "HH:mm:ss").alias("debut"),
            F.date_format(F.col("window.end"), "HH:mm:ss").alias("fin"),
            "categorie",
            "nb_achats",
            "qte_vendue",
            "ca_fenetre_dh",
        )
    )

    query_ventes = (
        ventes_fenetre.writeStream
        .outputMode("update")
        .format("console")
        .option("truncate", False)
        .option("checkpointLocation", os.path.join(CHECKPOINT_BASE, "ventes_fenetre"))
        .trigger(processingTime="5 seconds")
        .start()
    )

    # ------------------------------------------------------------------
    # Requête Streaming 2 : Détection d'alertes (Pics de trafic + Stock)
    # ------------------------------------------------------------------
    # Suivi cumulatif des quantités vendues par produit en mémoire driver (démo locale)
    ventes_cumulees = {}

    def detect_alerts(batch_df, batch_id: int):
        if batch_df.rdd.isEmpty():
            return

        batch_df.persist()
        alerts_records = []

        # A. Détection des PICS DE TRAFIC par produit dans le micro-lot
        traffic_df = (
            batch_df
            .groupBy("id_produit", "nom_produit", "categorie")
            .agg(F.count("*").alias("nb_events"))
            .filter(F.col("nb_events") >= SEUIL_PIC_TRAFIC)
        )
        for row in traffic_df.collect():
            msg = (
                f"[ALERTE PIC DE TRAFIC | Batch #{batch_id}] "
                f"Produit #{row['id_produit']} ({row['nom_produit']} - {row['categorie']}) : "
                f"{row['nb_events']} événements reçus en rafale !"
            )
            print(msg)
            alerts_records.append((
                batch_id,
                "PIC_TRAFIC",
                int(row["id_produit"]),
                row["nom_produit"],
                f"{row['nb_events']} événements sur le micro-lot",
            ))

        # B. Détection des RISQUES DE RUPTURE DE STOCK sur les achats
        achats_df = (
            batch_df
            .filter(F.col("action") == "purchase")
            .groupBy("id_produit", "nom_produit", "stock_disponible")
            .agg(F.sum("quantite").alias("qte_achetee"))
        )
        for row in achats_df.collect():
            pid = int(row["id_produit"])
            ventes_cumulees[pid] = ventes_cumulees.get(pid, 0) + int(row["qte_achetee"])
            stock_restant = max(0, int(row["stock_disponible"]) - ventes_cumulees[pid])
            if stock_restant <= SEUIL_STOCK_CRITIQUE:
                msg = (
                    f"[ALERTE STOCK CRITIQUE | Batch #{batch_id}] "
                    f"Produit #{pid} ({row['nom_produit']}) : "
                    f"stock estimé restant = {stock_restant} unités (seuil <= {SEUIL_STOCK_CRITIQUE}) !"
                )
                print(msg)
                alerts_records.append((
                    batch_id,
                    "RUPTURE_STOCK",
                    pid,
                    row["nom_produit"],
                    f"Stock restant estimé : {stock_restant} unités",
                ))

        # C. Sauvegarde des alertes en Parquet
        if alerts_records:
            alerts_schema = StructType([
                StructField("batch_id", IntegerType(), False),
                StructField("type_alerte", StringType(), False),
                StructField("id_produit", IntegerType(), False),
                StructField("nom_produit", StringType(), False),
                StructField("details", StringType(), False),
            ])
            alerts_df = (
                spark.createDataFrame(alerts_records, schema=alerts_schema)
                .withColumn("detected_at", F.current_timestamp())
            )
            alerts_df.write.mode("append").parquet(ALERTS_OUT_DIR)

        batch_df.unpersist()

    query_alerts = (
        enriched_stream.writeStream
        .foreachBatch(detect_alerts)
        .option("checkpointLocation", os.path.join(CHECKPOINT_BASE, "alerts"))
        .trigger(processingTime="5 seconds")
        .start()
    )

    try:
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("\nArrêt propre des requêtes Structured Streaming...")
        query_ventes.stop()
        query_alerts.stop()
    finally:
        spark.stop()
        print(f"Alertes sauvegardées dans : {ALERTS_OUT_DIR}")


if __name__ == "__main__":
    main()
