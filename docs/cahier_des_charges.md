# Cahier des Charges — Projet Big Data Apache Spark

> **Titre du projet :** SmartShop Analytics — Plateforme distribuée d’analyse, de surveillance en temps réel et de recommandation E-Commerce  
> **Module :** Processus Big Data (Apache Spark)  
> **Établissement :** EMSI  
> **Groupe (2 membres) :** Abdessamad Ait El Assri & Amine Saissi Hassani  
> **Encadrante :** *(Nom de l’enseignante à compléter)*  
> **Date :** Décembre 2026  

---

## 1. Contexte et Problématique

Les plateformes e-commerce produisent quotidiennement des volumes importants de données variées : profils clients, catalogues produits, historiques de commandes, avis utilisateurs et journaux de navigation (*clickstreams*). Ces données proviennent de sources hétérogènes (bases transactionnelles structurées, fichiers de logs bruts non structurés, flux d’événements en temps réel).

Les architectures traditionnelles centralisées atteignent rapidement leurs limites pour :
1. **Nettoyer et agréger** efficacement de grands volumes de logs bruts contenant des anomalies et des doublons ;
2. **Analyser** les performances commerciales (chiffre d’affaires, taux d’annulation, fidélité) à grande échelle ;
3. **Réagir en temps réel** aux pics de trafic et aux risques de rupture de stock ;
4. **Personnaliser l’expérience client** via des recommandations automatiques et l’identification de produits complémentaires.

---

## 2. Objectifs du Projet

L’objectif principal est de concevoir, développer et optimiser un pipeline de traitement de données distribué reposant sur l’écosystème **Apache Spark**, en couvrant de manière progressive l’ensemble des composants étudiés en cours et TP :

* **Spark RDD** : traitement bas niveau, parsing et nettoyage des logs de navigation ;
* **Spark DataFrames & Spark SQL** : modélisation analytique, stockage optimisé (Parquet) et calcul de KPI métier ;
* **Spark Streaming (Structured Streaming)** : ingestion et monitoring des ventes et stocks en temps réel ;
* **Spark MLlib** : moteur de recommandation de produits et segmentation de la clientèle ;
* **Spark GraphX / GraphFrames** : analyse des relations de co-achats entre produits sous forme de graphe.

---

## 3. Périmètre Fonctionnel et Utilisateurs Cibles

L’application s’adresse principalement aux profils métier suivants :
* **Responsable E-Commerce / Décideur :** consulte les indicateurs de ventes (CA, panier moyen, top produits, évolution mensuelle) et les segments clients.
* **Équipe Logistique & Stock :** reçoit les alertes de rupture de stock et suit les pics de demande en temps réel.
* **Équipe Marketing :** exploite les recommandations personnalisées (MLlib) et les groupes de produits achetés ensemble (GraphX) pour créer des campagnes et packs promotionnels.

---

## 4. Conception de la Base de Données

La base de données simule un système e-commerce complet composé de **5 tables structurées** et d’une **source de logs bruts** :

| Table / Source | Format brut | Format analytique | Colonnes principales |
| :--- | :--- | :--- | :--- |
| **`clients`** | CSV | Parquet | `id_client`, `nom`, `ville`, `pays`, `date_inscription` |
| **`produits`** | CSV | Parquet | `id_produit`, `nom_produit`, `categorie`, `prix_unitaire`, `stock_disponible` |
| **`commandes`** | CSV | Parquet *(partitionné par `statut`)* | `id_commande`, `id_client`, `date_commande`, `statut`, `montant_total` |
| **`lignes_commande`** | CSV | Parquet | `id_commande`, `id_produit`, `quantite`, `prix_applique` |
| **`avis_clients`** | CSV | Parquet | `id_client`, `id_produit`, `note` (1 à 5), `date_avis` |
| **`logs_clics`** | Log texte (`\|`) | Texte / Parquet nettoyé | `timestamp`, `id_client`, `id_produit`, `action` (`view`, `add_to_cart`, `purchase`) |

### Relations principales
* Un **client** passe `0..N` **commandes** et peut rédiger `0..N` **avis**.
* Une **commande** contient `1..N` **lignes de commande**, chacune référençant un **produit**.
* Les **logs de clics** tracent chaque interaction (`view`, `add_to_cart`, `purchase`) entre un client et un produit, et comportent volontairement des lignes corrompues et des doublons pour valider le pipeline de nettoyage.

---

## 5. Spécifications Fonctionnelles Détaillées

Le développement est découpé en **5 phases incrémentales** alignées sur l’avancement du module.

### Phase 1 : Traitement bas niveau avec **Spark RDD**
* **SF1.1 — Ingestion distribuée :** chargement du fichier `logs_clics.log` via `SparkContext.textFile`.
* **SF1.2 — Nettoyage & validation :** suppression des lignes vides, mal formées, identifiants invalides et actions inconnues (`map`, `filter`).
* **SF1.3 — Déduplication & mise en cache :** suppression des événements dupliqués (`distinct`) et persistance en mémoire (`cache`).
* **SF1.4 — Rapport de qualité :** comptage des lignes brutes, valides, corrompues et doublons supprimés.
* **SF1.5 — Entonnoir de conversion :** calcul par produit du nombre de vues, d’ajouts au panier, d’achats et du taux de conversion (`reduceByKey`, `sortBy`), avec export des logs propres.

### Phase 2 : Analyse structurée avec **Spark DataFrames & Spark SQL**
* **SF2.1 — Entrepôt analytique Parquet :** conversion des tables CSV en format colonne Parquet, avec partitionnement des commandes par `statut`.
* **SF2.2 — Synthèse globale (Spark SQL) :** calcul du chiffre d’affaires réalisé, nombre total de commandes, panier moyen et taux d’annulation.
* **SF2.3 — Analyses multidimensionnelles :**
  * Chiffre d’affaires et volumes par catégorie de produits ;
  * Chiffre d’affaires et panier moyen par ville et pays ;
  * Évolution mensuelle du chiffre d’affaires.
* **SF2.4 — Classements métier :**
  * Top 10 des produits les plus vendus croisés avec leur note moyenne (`avis_clients`) ;
  * Top 10 des clients les plus fidèles (nombre de commandes et montant cumulé).
* **SF2.5 — Fonctions de fenêtrage (*Window Functions*) :** classement des 3 meilleurs produits au sein de chaque catégorie via `DENSE_RANK()`.

### Phase 3 : Suivi en temps réel avec **Spark Streaming (Structured Streaming)**
* **SF3.1 — Simulation de flux :** générateur envoyant en continu de nouvelles commandes et événements de navigation (dépôt de fichiers JSON en continu ou topic Kafka).
* **SF3.2 — Fenêtres glissantes :** calcul en temps réel du chiffre d’affaires et du volume de commandes par fenêtre temporelle (ex. 1 à 5 minutes).
* **SF3.3 — Détection d’anomalies et alertes :**
  * Alerte automatique de **pic de trafic** sur un produit ;
  * Alerte de **rupture de stock imminente** lorsqu’un produit passe sous un seuil critique.

### Phase 4 : Intelligence prédictive avec **Spark MLlib**
* **SF4.1 — Système de recommandation :** entraînement d’un modèle de filtrage collaboratif **ALS (*Alternating Least Squares*)** sur la table `avis_clients` (évaluation via RMSE) pour générer les *Top-N* produits recommandés pour chaque client.
* **SF4.2 — Segmentation clients (RFM) :** application de l’algorithme **K-Means** sur les indicateurs *Récence, Fréquence, Montant* afin de regrouper les clients en profils homogènes (VIP, réguliers, occasionnels, à risque).

### Phase 5 : Analyse relationnelle avec **Spark GraphX / GraphFrames**
* **SF5.1 — Construction du graphe de co-achats :**
  * **Sommets (Vertices) :** les produits du catalogue ;
  * **Arêtes (Edges) :** paires de produits achetés dans une même commande, pondérées par la fréquence de co-achat.
* **SF5.2 — Produits pivots (PageRank) :** identification des produits les plus influents qui déclenchent le plus d’achats associés.
* **SF5.3 — Communautés de produits (Connected Components) :** détection de groupes de produits fortement liés pour suggérer des packs promotionnels.

---

## 6. Architecture Technique

```mermaid
flowchart LR
    A["Sources de données<br/>(CSV + Logs bruts + Flux JSON/Kafka)"] --> B["Phase 1 : Spark RDD<br/>(Nettoyage & Logs)"]
    A --> C["Phase 2 : DataFrames & SQL<br/>(Entrepôt Parquet & KPIs)"]
    A --> D["Phase 3 : Spark Streaming<br/>(Alertes & Fenêtres temps réel)"]
    C --> E["Phase 4 : Spark MLlib<br/>(Recommandation ALS & K-Means)"]
    C --> F["Phase 5 : GraphX / GraphFrames<br/>(Graphe de co-achats)"]
    B --> G["Stockage Analytique<br/>(Parquet / Sorties KPIs)"]
    C --> G
    D --> G
    E --> G
    F --> G
```

### Stack technologique
* **Moteur de traitement :** Apache Spark 3.5 (`PySpark` ; `GraphFrames` sur GraphX pour la Phase 5)
* **Langage :** Python 3.9+ (et SQL via Spark SQL)
* **Runtime :** OpenJDK 17
* **Formats de stockage :** CSV / Logs texte (entrée), **Apache Parquet** (couche analytique optimisée)
* **Visualisation (optionnelle) :** Jupyter Notebook ou tableau de bord léger (Streamlit)

---

## 7. Spécifications Non Fonctionnelles

* **Scalabilité :** tous les traitements reposent sur les abstractions distribuées de Spark (sans chargement complet en mémoire locale via `collect()` sur de gros volumes).
* **Optimisation :** utilisation du format colonne Parquet, partitionnement pertinent (`statut`), et mise en cache (`cache()`) des RDD/DataFrames réutilisés plusieurs fois.
* **Qualité & maintenabilité :** code modulaire séparé par phase (`src/phase1_rdd.py`, `src/phase2_dataframes_sql.py`, etc.) et reproductible grâce à un générateur de données dédié (`src/generate_data.py`).
* **Reproductibilité :** gestion des dépendances via `requirements.txt` et environnement virtuel Python.

---

## 8. Organisation du Groupe et Planning Prévisionnel

### Répartition du travail (groupe de 2 membres)
| Membre | Responsabilités principales |
| :--- | :--- |
| **Abdessamad Ait El Assri** | Modélisation & génération de la base de données, **Phase 1 (Spark RDD)**, **Phase 3 (Spark Streaming)** et système d’alertes |
| **Amine Saissi Hassani** | Entrepôt analytique Parquet, **Phase 2 (DataFrames & Spark SQL)**, **Phase 4 (MLlib)** et **Phase 5 (GraphX / GraphFrames)** |

*L’intégration globale, les tests et la rédaction du rapport final sont assurés conjointement par les deux membres.*

### Livrables attendus en fin de module
1. **L’application complète** couvrant les 5 phases Spark (code source documenté + jeu de données/générateur).
2. **Le rapport de projet** présentant les objectifs, les spécifications fonctionnelles, l’architecture, les étapes d’implémentation, les résultats obtenus et les optimisations réalisées.
