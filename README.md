# SmartShop Analytics — Projet Big Data Apache Spark (E-Commerce)

Plateforme distribuée d'analyse et de recommandation e-commerce réalisée avec **Apache Spark (PySpark)**.

## 1. Prérequis système
* **Java (JDK 11 ou 17)** : déjà installé sur votre machine (`OpenJDK 17`).
* **Python 3.9+** : déjà installé (`Python 3.9.6`).

## 2. Installation des bibliothèques Python
Exécutez les commandes suivantes dans un terminal à la racine du projet :

```bash
# 1. Créer un environnement virtuel
python3 -m venv .venv

# 2. Activer l'environnement virtuel (macOS / Linux)
source .venv/bin/activate

# 3. Mettre à jour pip et installer les dépendances
pip install --upgrade pip
pip install -r requirements.txt
```

## 3. Structure du projet
```
processus_bigdata/
├── README.md
├── requirements.txt
├── docs/
│   └── cahier_des_charges.md      # Document descriptif du projet
├── data/
│   ├── raw/                       # Base de données brute (CSV + logs clics)
│   └── processed/                 # Données nettoyées en Parquet + résultats KPI
└── src/
    ├── generate_data.py           # Génère la base de données e-commerce
    ├── phase1_rdd.py               # Phase 1 : Nettoyage & agrégations RDD
    ├── phase2_dataframes_sql.py    # Phase 2 : DataFrames, Parquet & Spark SQL
    ├── phase3_stream_producer.py   # Phase 3 : Simulateur de flux JSON temps réel
    ├── phase3_streaming.py         # Phase 3 : Spark Structured Streaming & alertes
    ├── phase4_mllib.py             # Phase 4 : Recommandation ALS & Segmentation RFM (MLlib)
    ├── phase5_graphframes.py       # Phase 5 : Graphe de co-achats (GraphX / GraphFrames)
    └── dashboard.py                # Interface web Streamlit (http://localhost:8501)
```

## 4. Exécution (Phases 1 à 5)

```bash
# Étape 0 : Générer la base de données (déjà générée, ré-exécutable à tout moment)
python3 src/generate_data.py

# Étape 1 : Lancer la Phase 1 (Spark RDD sur les logs de clics)
python3 src/phase1_rdd.py

# Étape 2 : Lancer la Phase 2 (DataFrames, base analytique Parquet & Spark SQL)
python3 src/phase2_dataframes_sql.py

# Étape 3 : Lancer la Phase 3 (Spark Structured Streaming — nécessite 2 terminaux)
# Terminal 1 (moteur Streaming) :
python3 src/phase3_streaming.py

# Terminal 2 (producteur de flux JSON, avec .venv activé) :
python3 src/phase3_stream_producer.py

# Étape 4 : Lancer la Phase 4 (MLlib — Recommandation ALS & K-Means RFM)
python3 src/phase4_mllib.py

# Étape 5 : Lancer la Phase 5 (GraphX / GraphFrames — Co-achats, PageRank, Communautés)
pip install graphframes
python3 src/phase5_graphframes.py

# Étape 6 : Lancer le Dashboard Web (accessible sur http://localhost:8501)
pip install streamlit
streamlit run src/dashboard.py
```
