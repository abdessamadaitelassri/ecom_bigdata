"""
SmartShop Analytics — Interface Web Professionnelle (Streamlit + Altair)
------------------------------------------------------------------------
Visualise de manière claire et épurée les résultats des 5 phases Apache Spark :
  - Vue d'ensemble exécutive
  - Phase 1 : Spark RDD (Logs de clics & entonnoir de conversion)
  - Phase 2 : DataFrames & Spark SQL (KPIs commerciaux)
  - Phase 3 : Spark Structured Streaming (Alertes temps réel)
  - Phase 4 : Spark MLlib (Recommandations ALS & Segmentation RFM)
  - Phase 5 : Spark GraphX / GraphFrames (Co-achats, PageRank, Packs)

Lancement :
  streamlit run src/dashboard.py
"""

import glob
import os
import altair as alt
import pandas as pd
import streamlit as st

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PROCESSED_DIR = os.path.join(BASE_DIR, "data", "processed")

st.set_page_config(
    page_title="SmartShop Analytics",
    page_icon="S",
    layout="wide",
    initial_sidebar_state="expanded",
)

# ------------------------------------------------------------------
# Style CSS épuré et professionnel
# ------------------------------------------------------------------
st.markdown(
    """
    <style>
      .block-container {
        padding-top: 1.5rem;
        padding-bottom: 2rem;
        max-width: 1280px;
      }
      /* En-tête principal */
      .app-header {
        background: linear-gradient(135deg, #0F172A 0%, #1E3A8A 100%);
        color: #FFFFFF;
        padding: 1.4rem 1.8rem;
        border-radius: 12px;
        margin-bottom: 1.5rem;
        box-shadow: 0 4px 14px rgba(15, 23, 42, 0.08);
      }
      .app-header .badge {
        display: inline-block;
        font-size: 0.72rem;
        text-transform: uppercase;
        letter-spacing: 0.08em;
        background: rgba(255, 255, 255, 0.14);
        padding: 3px 10px;
        border-radius: 999px;
        margin-bottom: 0.45rem;
      }
      .app-header h1 {
        margin: 0;
        font-size: 1.65rem;
        font-weight: 700;
        color: #FFFFFF;
      }
      .app-header p {
        margin: 0.3rem 0 0 0;
        font-size: 0.92rem;
        color: #CBD5E1;
      }
      /* Cartes KPI */
      div[data-testid="stMetric"] {
        background-color: #FFFFFF;
        border: 1px solid #E2E8F0;
        border-top: 3px solid #1D4ED8;
        border-radius: 10px;
        padding: 0.9rem 1.1rem;
        box-shadow: 0 1px 4px rgba(15, 23, 42, 0.04);
      }
      div[data-testid="stMetricLabel"] {
        font-size: 0.82rem;
        color: #475569;
        font-weight: 600;
      }
      div[data-testid="stMetricValue"] {
        font-size: 1.55rem;
        color: #0F172A;
        font-weight: 700;
      }
      /* Titres de section */
      .section-title {
        font-size: 1.08rem;
        font-weight: 700;
        color: #0F172A;
        margin: 1.1rem 0 0.6rem 0;
        padding-bottom: 0.3rem;
        border-bottom: 1px solid #E2E8F0;
      }
      /* Sidebar */
      section[data-testid="stSidebar"] {
        border-right: 1px solid #E2E8F0;
      }
      /* Masquer le menu hamburger par défaut pour un rendu plus propre */
      #MainMenu {visibility: hidden;}
      footer {visibility: hidden;}
    </style>
    """,
    unsafe_allow_html=True,
)


# ------------------------------------------------------------------
# Fonctions de lecture des données Spark (Parquet & RDD)
# ------------------------------------------------------------------
@st.cache_data(ttl=15)
def read_parquet_safe(rel_path: str):
    full_path = os.path.join(PROCESSED_DIR, rel_path)
    if not os.path.exists(full_path):
        return None
    try:
        return pd.read_parquet(full_path)
    except Exception:
        return None


@st.cache_data(ttl=15)
def read_rdd_logs():
    folder = os.path.join(PROCESSED_DIR, "logs_clics_clean")
    files = glob.glob(os.path.join(folder, "part-*"))
    if not files:
        return None
    dfs = [
        pd.read_csv(f, names=["timestamp", "id_client", "id_produit", "action"])
        for f in files
    ]
    return pd.concat(dfs, ignore_index=True) if dfs else None


def fmt_int(val) -> str:
    return f"{int(val):,}".replace(",", " ")


def fmt_dh(val) -> str:
    return f"{float(val):,.0f} DH".replace(",", " ")


def render_header(badge: str, title: str, subtitle: str):
    st.markdown(
        f"""
        <div class="app-header">
          <div class="badge">{badge}</div>
          <h1>{title}</h1>
          <p>{subtitle}</p>
        </div>
        """,
        unsafe_allow_html=True,
    )


# ------------------------------------------------------------------
# Navigation latérale
# ------------------------------------------------------------------
with st.sidebar:
    st.markdown("### SmartShop Analytics")
    st.caption("EMSI · Module Processus Big Data")
    st.divider()

    page = st.radio(
        "Navigation",
        [
            "Vue d'ensemble",
            "Phase 1 · Spark RDD",
            "Phase 2 · Spark SQL",
            "Phase 3 · Streaming",
            "Phase 4 · MLlib",
            "Phase 5 · GraphX",
        ],
        label_visibility="collapsed",
    )

    st.divider()
    if st.button("Actualiser les données", use_container_width=True):
        st.cache_data.clear()
        st.rerun()

    st.markdown("**Statut du pipeline**")
    status_items = [
        ("Phase 1 · RDD", os.path.exists(os.path.join(PROCESSED_DIR, "logs_clics_clean"))),
        ("Phase 2 · SQL", os.path.exists(os.path.join(PROCESSED_DIR, "kpis", "ca_categorie"))),
        ("Phase 3 · Streaming", os.path.exists(os.path.join(PROCESSED_DIR, "streaming_alerts"))),
        ("Phase 4 · MLlib", os.path.exists(os.path.join(PROCESSED_DIR, "mllib", "recommandations_als"))),
        ("Phase 5 · GraphX", os.path.exists(os.path.join(PROCESSED_DIR, "graphx", "pagerank_produits"))),
    ]
    for name, ok in status_items:
        dot = "🟢" if ok else "⚪"
        st.caption(f"{dot}  {name}")

    st.divider()
    st.caption("Réalisé par :")
    st.caption("Abdessamad Ait El Assri")
    st.caption("Amine Saissi Hassani")


# ------------------------------------------------------------------
# PAGE 0 : VUE D'ENSEMBLE
# ------------------------------------------------------------------
if page == "Vue d'ensemble":
    render_header(
        "Tableau de bord exécutif",
        "SmartShop Analytics — Pipeline Apache Spark",
        "Synthèse globale des indicateurs e-commerce issus des traitements distribués Spark.",
    )

    cmd_df = read_parquet_safe("parquet/commandes")
    ca_cat = read_parquet_safe("kpis/ca_categorie")
    logs_df = read_rdd_logs()
    alerts_df = read_parquet_safe("streaming_alerts")

    c1, c2, c3, c4 = st.columns(4)
    if cmd_df is not None:
        valides = cmd_df[cmd_df["statut"] != "annulee"]
        c1.metric("Chiffre d'affaires", fmt_dh(valides["montant_total"].sum()))
        c2.metric("Commandes valides", fmt_int(len(valides)))
        c3.metric("Panier moyen", f"{valides['montant_total'].mean():,.2f} DH".replace(",", " "))
    else:
        c1.metric("Chiffre d'affaires", "—")
        c2.metric("Commandes valides", "—")
        c3.metric("Panier moyen", "—")

    if logs_df is not None:
        c4.metric("Logs clics nettoyés", fmt_int(len(logs_df)))
    else:
        c4.metric("Logs clics nettoyés", "—")

    col_left, col_right = st.columns(2)
    with col_left:
        st.markdown('<div class="section-title">Chiffre d\'affaires par catégorie</div>', unsafe_allow_html=True)
        if ca_cat is not None:
            chart_cat = (
                alt.Chart(ca_cat)
                .mark_bar(cornerRadiusTopRight=5, cornerRadiusBottomRight=5, color="#1D4ED8")
                .encode(
                    x=alt.X("ca_categorie_dh:Q", title="Chiffre d'affaires (DH)"),
                    y=alt.Y("categorie:N", sort="-x", title=None),
                    tooltip=[
                        alt.Tooltip("categorie:N", title="Catégorie"),
                        alt.Tooltip("ca_categorie_dh:Q", title="CA (DH)", format=",.0f"),
                        alt.Tooltip("quantite_vendue:Q", title="Quantité vendue", format=","),
                    ],
                )
                .properties(height=270)
            )
            st.altair_chart(chart_cat, use_container_width=True)
        else:
            st.info("Exécutez `python3 src/phase2_dataframes_sql.py` pour afficher ce graphique.")

    with col_right:
        st.markdown('<div class="section-title">Évolution mensuelle du chiffre d\'affaires</div>', unsafe_allow_html=True)
        if cmd_df is not None and "annee_mois" in cmd_df.columns:
            monthly = (
                cmd_df[cmd_df["statut"] != "annulee"]
                .groupby("annee_mois", as_index=False)["montant_total"]
                .sum()
                .sort_values("annee_mois")
                .tail(12)
            )
            chart_month = (
                alt.Chart(monthly)
                .mark_area(
                    line={"color": "#1D4ED8", "strokeWidth": 2.5},
                    color=alt.Gradient(
                        gradient="linear",
                        stops=[
                            alt.GradientStop(color="rgba(29, 78, 216, 0.28)", offset=0),
                            alt.GradientStop(color="rgba(29, 78, 216, 0.02)", offset=1),
                        ],
                        x1=1, x2=1, y1=0, y2=1,
                    ),
                )
                .encode(
                    x=alt.X("annee_mois:N", title="Mois", axis=alt.Axis(labelAngle=-35)),
                    y=alt.Y("montant_total:Q", title="CA (DH)"),
                    tooltip=[
                        alt.Tooltip("annee_mois:N", title="Mois"),
                        alt.Tooltip("montant_total:Q", title="CA (DH)", format=",.0f"),
                    ],
                )
                .properties(height=270)
            )
            st.altair_chart(chart_month, use_container_width=True)
        else:
            st.info("Exécutez `python3 src/phase2_dataframes_sql.py` pour afficher l'évolution mensuelle.")

    if alerts_df is not None and not alerts_df.empty:
        st.markdown('<div class="section-title">Dernières alertes temps réel (Streaming)</div>', unsafe_allow_html=True)
        st.dataframe(
            alerts_df.sort_values("detected_at", ascending=False).head(5),
            use_container_width=True,
            hide_index=True,
        )


# ------------------------------------------------------------------
# PAGE 1 : PHASE 1 — SPARK RDD
# ------------------------------------------------------------------
elif page == "Phase 1 · Spark RDD":
    render_header(
        "Phase 1 · Traitement bas niveau",
        "Nettoyage et analyse des logs de clics (Spark RDD)",
        "Parsing distribué, suppression des lignes corrompues et doublons, calcul de l'entonnoir de conversion.",
    )
    logs_df = read_rdd_logs()
    if logs_df is None or logs_df.empty:
        st.info("Lancez `python3 src/phase1_rdd.py` pour générer les résultats de la Phase 1.")
    else:
        counts = logs_df["action"].value_counts()
        views = int(counts.get("view", 0))
        carts = int(counts.get("add_to_cart", 0))
        purchases = int(counts.get("purchase", 0))
        conv = (purchases / views * 100) if views > 0 else 0.0

        c1, c2, c3, c4 = st.columns(4)
        c1.metric("Événements propres", fmt_int(len(logs_df)))
        c2.metric("Consultations (view)", fmt_int(views))
        c3.metric("Ajouts au panier", fmt_int(carts))
        c4.metric("Taux de conversion", f"{conv:.2f} %")

        col1, col2 = st.columns(2)
        with col1:
            st.markdown('<div class="section-title">Entonnoir des actions utilisateurs</div>', unsafe_allow_html=True)
            funnel_df = pd.DataFrame({
                "Action": ["Vues (view)", "Ajouts panier", "Achats (purchase)"],
                "Volume": [views, carts, purchases],
            })
            chart = (
                alt.Chart(funnel_df)
                .mark_bar(cornerRadiusTopRight=5, cornerRadiusBottomRight=5)
                .encode(
                    x=alt.X("Volume:Q", title="Nombre d'événements"),
                    y=alt.Y("Action:N", sort=None, title=None),
                    color=alt.Color(
                        "Action:N",
                        scale=alt.Scale(range=["#1D4ED8", "#3B82F6", "#0D9488"]),
                        legend=None,
                    ),
                    tooltip=["Action", alt.Tooltip("Volume:Q", format=",")],
                )
                .properties(height=250)
            )
            st.altair_chart(chart, use_container_width=True)

        with col2:
            st.markdown('<div class="section-title">Top 10 des produits les plus consultés</div>', unsafe_allow_html=True)
            top_views = (
                logs_df[logs_df["action"] == "view"]
                .groupby("id_produit")
                .size()
                .reset_index(name="nb_vues")
                .sort_values("nb_vues", ascending=False)
                .head(10)
            )
            st.dataframe(top_views, use_container_width=True, hide_index=True)


# ------------------------------------------------------------------
# PAGE 2 : PHASE 2 — DATAFRAMES & SPARK SQL
# ------------------------------------------------------------------
elif page == "Phase 2 · Spark SQL":
    render_header(
        "Phase 2 · Analytique structurée",
        "Entrepôt Parquet & KPIs commerciaux (DataFrames / Spark SQL)",
        "Requêtes distribuées, jointures multi-tables et fonctions de fenêtrage (Window Functions).",
    )
    ca_cat = read_parquet_safe("kpis/ca_categorie")
    ca_ville = read_parquet_safe("kpis/ca_ville")
    top_prod = read_parquet_safe("kpis/top_produits")
    top3_cat = read_parquet_safe("kpis/top3_par_categorie")
    cmd_df = read_parquet_safe("parquet/commandes")

    if ca_cat is None:
        st.info("Lancez `python3 src/phase2_dataframes_sql.py` pour générer les résultats de la Phase 2.")
    else:
        if cmd_df is not None:
            valides = cmd_df[cmd_df["statut"] != "annulee"]
            c1, c2, c3, c4 = st.columns(4)
            c1.metric("Chiffre d'affaires", fmt_dh(valides["montant_total"].sum()))
            c2.metric("Commandes totales", fmt_int(len(cmd_df)))
            c3.metric("Panier moyen", f"{valides['montant_total'].mean():,.2f} DH".replace(",", " "))
            c4.metric("Taux d'annulation", f"{(cmd_df['statut'] == 'annulee').mean() * 100:.2f} %")

        col1, col2 = st.columns(2)
        with col1:
            st.markdown('<div class="section-title">CA par catégorie (DH)</div>', unsafe_allow_html=True)
            chart1 = (
                alt.Chart(ca_cat)
                .mark_bar(cornerRadiusTopRight=5, cornerRadiusBottomRight=5, color="#1D4ED8")
                .encode(
                    x=alt.X("ca_categorie_dh:Q", title="CA (DH)"),
                    y=alt.Y("categorie:N", sort="-x", title=None),
                    tooltip=["categorie", alt.Tooltip("ca_categorie_dh:Q", format=",.0f")],
                )
                .properties(height=260)
            )
            st.altair_chart(chart1, use_container_width=True)

        with col2:
            if ca_ville is not None:
                st.markdown('<div class="section-title">CA par ville (DH)</div>', unsafe_allow_html=True)
                chart2 = (
                    alt.Chart(ca_ville)
                    .mark_bar(cornerRadiusTopRight=5, cornerRadiusBottomRight=5, color="#0D9488")
                    .encode(
                        x=alt.X("ca_total_dh:Q", title="CA (DH)"),
                        y=alt.Y("ville:N", sort="-x", title=None),
                        tooltip=["ville", "pays", alt.Tooltip("ca_total_dh:Q", format=",.0f")],
                    )
                    .properties(height=260)
                )
                st.altair_chart(chart2, use_container_width=True)

        if top_prod is not None:
            st.markdown('<div class="section-title">Top 10 produits par chiffre d\'affaires et note moyenne</div>', unsafe_allow_html=True)
            st.dataframe(top_prod, use_container_width=True, hide_index=True)

        if top3_cat is not None:
            st.markdown('<div class="section-title">Top 3 produits par catégorie (Window Function DENSE_RANK)</div>', unsafe_allow_html=True)
            cats = ["Toutes"] + sorted(top3_cat["categorie"].unique().tolist())
            selected_cat = st.selectbox("Filtrer par catégorie :", cats)
            df_show = top3_cat if selected_cat == "Toutes" else top3_cat[top3_cat["categorie"] == selected_cat]
            st.dataframe(df_show, use_container_width=True, hide_index=True)


# ------------------------------------------------------------------
# PAGE 3 : PHASE 3 — SPARK STREAMING
# ------------------------------------------------------------------
elif page == "Phase 3 · Streaming":
    render_header(
        "Phase 3 · Temps réel",
        "Surveillance et alertes (Spark Structured Streaming)",
        "Détection automatique des pics de trafic et des risques de rupture de stock sur flux continu.",
    )
    alerts_df = read_parquet_safe("streaming_alerts")
    if alerts_df is None or alerts_df.empty:
        st.info(
            "Aucune alerte enregistrée pour le moment. Lancez `python3 src/phase3_streaming.py` et "
            "`python3 src/phase3_stream_producer.py` dans deux terminaux, puis cliquez sur **Actualiser les données**."
        )
    else:
        c1, c2, c3 = st.columns(3)
        c1.metric("Total alertes détectées", fmt_int(len(alerts_df)))
        c2.metric("Alertes pics de trafic", fmt_int((alerts_df["type_alerte"] == "PIC_TRAFIC").sum()))
        c3.metric("Alertes stock critique", fmt_int((alerts_df["type_alerte"] == "RUPTURE_STOCK").sum()))

        types = sorted(alerts_df["type_alerte"].unique().tolist())
        selected = st.multiselect("Filtrer par type d'alerte :", options=types, default=types)
        filtered = alerts_df[alerts_df["type_alerte"].isin(selected)].sort_values("detected_at", ascending=False)

        st.markdown('<div class="section-title">Journal des alertes temps réel</div>', unsafe_allow_html=True)
        st.dataframe(filtered, use_container_width=True, hide_index=True)


# ------------------------------------------------------------------
# PAGE 4 : PHASE 4 — SPARK MLLIB
# ------------------------------------------------------------------
elif page == "Phase 4 · MLlib":
    render_header(
        "Phase 4 · Intelligence prédictive",
        "Recommandation ALS & Segmentation RFM (Spark MLlib)",
        "Filtrage collaboratif pour la personnalisation produit et clustering K-Means sur la base client.",
    )
    recs_df = read_parquet_safe("mllib/recommandations_als")
    rfm_df = read_parquet_safe("mllib/segments_clients_rfm")

    if recs_df is None and rfm_df is None:
        st.info("Lancez `python3 src/phase4_mllib.py` pour générer les recommandations et les segments clients.")
    else:
        if recs_df is not None:
            st.markdown('<div class="section-title">Recommandations personnalisées par client (ALS)</div>', unsafe_allow_html=True)
            clients_list = sorted(recs_df["id_client"].dropna().unique().tolist())
            selected_client = st.selectbox("Sélectionner un client (ID) :", clients_list, index=0)
            client_recs = (
                recs_df[recs_df["id_client"] == selected_client]
                .sort_values("score_predit", ascending=False)
            )
            st.dataframe(client_recs, use_container_width=True, hide_index=True)

        if rfm_df is not None:
            st.markdown('<div class="section-title">Segmentation clientèle RFM (K-Means)</div>', unsafe_allow_html=True)
            seg_summary = (
                rfm_df.groupby("segment")
                .agg(
                    nb_clients=("id_client", "count"),
                    recence_moy_j=("recence_jours", "mean"),
                    frequence_moy=("frequence", "mean"),
                    montant_moy_dh=("montant_total", "mean"),
                )
                .round(2)
                .sort_values("montant_moy_dh", ascending=False)
                .reset_index()
            )
            col1, col2 = st.columns([1, 1.3])
            with col1:
                chart_rfm = (
                    alt.Chart(seg_summary)
                    .mark_bar(cornerRadiusTopRight=5, cornerRadiusBottomRight=5)
                    .encode(
                        x=alt.X("nb_clients:Q", title="Nombre de clients"),
                        y=alt.Y("segment:N", sort="-x", title=None),
                        color=alt.Color(
                            "segment:N",
                            scale=alt.Scale(range=["#1E3A8A", "#1D4ED8", "#0D9488", "#64748B"]),
                            legend=None,
                        ),
                        tooltip=["segment", "nb_clients", alt.Tooltip("montant_moy_dh:Q", format=",.0f")],
                    )
                    .properties(height=240)
                )
                st.altair_chart(chart_rfm, use_container_width=True)
            with col2:
                st.dataframe(seg_summary, use_container_width=True, hide_index=True)


# ------------------------------------------------------------------
# PAGE 5 : PHASE 5 — GRAPHX / GRAPHFRAMES
# ------------------------------------------------------------------
elif page == "Phase 5 · GraphX":
    render_header(
        "Phase 5 · Analyse relationnelle",
        "Graphe de co-achats produits (Spark GraphX / GraphFrames)",
        "Identification des produits pivots (PageRank), des paires associées et des packs (Triangle Count).",
    )
    pr_df = read_parquet_safe("graphx/pagerank_produits")
    paires_df = read_parquet_safe("graphx/co_achats_paires")
    tri_df = read_parquet_safe("graphx/triangles_produits")

    if pr_df is None:
        st.info("Lancez `python3 src/phase5_graphframes.py` pour générer les résultats GraphX/GraphFrames.")
    else:
        col1, col2 = st.columns(2)
        with col1:
            st.markdown('<div class="section-title">Top 10 produits pivots (PageRank)</div>', unsafe_allow_html=True)
            top_pr = pr_df.sort_values("score_pagerank", ascending=False).head(10)
            chart_pr = (
                alt.Chart(top_pr)
                .mark_bar(cornerRadiusTopRight=5, cornerRadiusBottomRight=5, color="#1D4ED8")
                .encode(
                    x=alt.X("score_pagerank:Q", title="Score PageRank"),
                    y=alt.Y("nom_produit:N", sort="-x", title=None),
                    tooltip=["nom_produit", "categorie", "score_pagerank"],
                )
                .properties(height=300)
            )
            st.altair_chart(chart_pr, use_container_width=True)

        with col2:
            if tri_df is not None:
                st.markdown('<div class="section-title">Top 10 produits en packs de 3 (Triangle Count)</div>', unsafe_allow_html=True)
                st.dataframe(
                    tri_df.sort_values("nb_triangles", ascending=False).head(10),
                    use_container_width=True,
                    hide_index=True,
                )

        if paires_df is not None:
            st.markdown('<div class="section-title">Top 15 des paires de produits achetés ensemble</div>', unsafe_allow_html=True)
            st.dataframe(
                paires_df.sort_values("nb_co_achats", ascending=False).head(15),
                use_container_width=True,
                hide_index=True,
            )
