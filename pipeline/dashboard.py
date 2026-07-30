import streamlit as st
import pandas as pd
import glob
import os
from datetime import datetime

RECOMMENDED_DIR = "data/recommended"

STATUS_COLORS = {
    "undersized": "#e74c3c",       
    "oversized": "#f39c12",        
    "good": "#27ae60",             
    "insufficient_data": "#95a5a6",  
    "unknown": "#657071",          
}

STATUS_LABELS_FR = {
    "undersized": "Sous-dimensionné",
    "oversized": "Sur-dimensionné",
    "good": "Bien dimensionné",
    "insufficient_data": "Données insuffisantes",
    "unknown": "Statut inconnu",
}

st.set_page_config(
    page_title="Rightsizing Dashboard",
    page_icon="📊",
    layout="wide",
)


@st.cache_data(ttl=60)
def load_latest_recommendations():
    files = glob.glob(os.path.join(RECOMMENDED_DIR, "recommendations_*.csv"))
    if not files:
        return None, None
    latest = max(files, key=os.path.getctime)
    df = pd.read_csv(latest)
    return df, latest


def format_unix(ts):
    if pd.isna(ts):
        return "—"
    return datetime.fromtimestamp(int(ts)).strftime("%d/%m/%Y %H:%M")


def status_badge(status):
    color = STATUS_COLORS.get(status, "#000000")
    label = STATUS_LABELS_FR.get(status, status)
    return f'<span style="background-color:{color};color:white;padding:3px 10px;border-radius:12px;font-size:0.85em;">{label}</span>'


def main():
    st.title("📊 Rightsizing Dashboard")
    st.caption("Analyse du dimensionnement des machines à partir des données Zabbix")

    df, source_file = load_latest_recommendations()

    if df is None:
        st.warning(
            "Aucun fichier de recommandations trouvé dans "
            f"`{RECOMMENDED_DIR}`. Lance d'abord la pipeline "
            "(`extract.py` → `clean.py` → `classify.py` → `recommend.py`)."
        )
        return

    st.caption(f"Source : `{source_file}`")

    # ---------------- Filtres (barre latérale) ----------------
    st.sidebar.header("Filtres")

    hosts = sorted(df["host"].unique())
    selected_hosts = st.sidebar.multiselect("Machines", hosts, default=hosts)

    statuses = sorted(df["status"].unique())
    selected_statuses = st.sidebar.multiselect(
        "Statuts", statuses, default=statuses,
        format_func=lambda s: STATUS_LABELS_FR.get(s, s)
    )

    only_latest_session = st.sidebar.checkbox(
        "Afficher uniquement la dernière session par machine", value=True
    )

    filtered = df[df["host"].isin(selected_hosts) & df["status"].isin(selected_statuses)].copy()

    if only_latest_session:
        idx = filtered.groupby("host")["host_session_id"].idxmax()
        filtered = filtered.loc[idx]

    # ---------------- Vue d'ensemble ----------------
    st.subheader("Vue d'ensemble")

    overview = df.copy()
    if only_latest_session:
        idx = overview.groupby("host")["host_session_id"].idxmax()
        overview = overview.loc[idx]

    cols = st.columns(len(STATUS_COLORS))
    for col, (status, color) in zip(cols, STATUS_COLORS.items()):
        count = (overview["status"] == status).sum()
        with col:
            st.markdown(
                f'<div style="text-align:center;padding:10px;border-radius:8px;'
                f'background-color:{color}22;border:1px solid {color};">'
                f'<div style="font-size:1.8em;font-weight:bold;color:{color};">{count}</div>'
                f'<div style="font-size:0.85em;">{STATUS_LABELS_FR[status]}</div>'
                f'</div>',
                unsafe_allow_html=True,
            )

    st.divider()

    # ---------------- Tableau détaillé ----------------
    st.subheader("Détail par machine")

    if filtered.empty:
        st.info("Aucune donnée ne correspond aux filtres sélectionnés.")
        return

    for _, row in filtered.sort_values(["host", "host_session_id"]).iterrows():
        with st.container(border=True):
            header_col, badge_col = st.columns([3, 1])
            with header_col:
                st.markdown(f"### {row['host']}  \n"
                            f"<span style='color:gray;font-size:0.85em;'>Session #{row['host_session_id']} "
                            f"— {format_unix(row.get('start_time'))} → {format_unix(row.get('end_time'))} "
                            f"({int(row['n_points'])} points)</span>",
                            unsafe_allow_html=True)
            with badge_col:
                st.markdown(status_badge(row["status"]), unsafe_allow_html=True)

            if row["status"] not in ("insufficient_data", "unknown"):
                metric_cols = st.columns(4)
                metrics_to_show = [
                    ("CPU (P95)", row.get("p95_cpu"), "%"),
                    ("Mémoire dispo (P5)", row.get("p5_mem_available"), "%"),
                    ("Disque (P95)", row.get("p95_disk_pused"), "%"),
                    ("Load moyen", row.get("mean_load_avg1"), ""),
                ]
                for col, (label, value, unit) in zip(metric_cols, metrics_to_show):
                    with col:
                        if pd.notna(value):
                            st.metric(label, f"{value:.1f}{unit}")
                        else:
                            st.metric(label, "—")

            st.markdown(f"**Action recommandée :** {row['recommended_action']}")
            with st.expander("Explication"):
                st.write(row.get("recommendation_explanation", row.get("reason", "—")))

    st.divider()
    with st.expander("Voir les données brutes"):
        st.dataframe(filtered, use_container_width=True)


if __name__ == "__main__":
    main()