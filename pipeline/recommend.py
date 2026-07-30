import pandas as pd
from psycopg2.extras import execute_values

from db import get_connection, get_engine

THRESH_CPU_HIGH = 80
THRESH_MEM_LOW = 20
THRESH_DISK_HIGH = 85
THRESH_LOAD_HIGH = 4

THRESH_CPU_LOW = 15
THRESH_MEM_HIGH = 70
THRESH_DISK_LOW = 25
THRESH_LOAD_LOW = 0.5

CPU_STEP_VCPU = 2
RAM_STEP_GB = 4
DISK_STEP_GB = 20


def load_unrecommended_classifications():
    engine = get_engine()
    df = pd.read_sql("""
        SELECT c.id, c.host, c.host_session_id, c.status, c.reason,
               c.p95_cpu, c.p5_mem_available, c.p95_disk_pused, c.mean_load_avg1,
               c.n_points, c.n_points_full_session
        FROM classifications c
        LEFT JOIN recommendations r ON r.classification_id = c.id
        WHERE r.id IS NULL
        ORDER BY c.host, c.host_session_id
    """, engine)
    print(f"{len(df)} classification(s) sans recommandation à traiter")
    return df


def recommend_undersized(row):
    actions = []
    explanations = []

    if pd.notna(row["p95_cpu"]) and row["p95_cpu"] > THRESH_CPU_HIGH:
        actions.append(f"Ajouter au minimum {CPU_STEP_VCPU} vCPU")
        explanations.append(f"CPU saturé (P95 = {row['p95_cpu']:.1f}%, seuil = {THRESH_CPU_HIGH}%)")

    if pd.notna(row["p5_mem_available"]) and row["p5_mem_available"] < THRESH_MEM_LOW:
        actions.append(f"Augmenter la RAM d'un minimum de {RAM_STEP_GB} Go")
        explanations.append(f"Mémoire disponible critique (P5 = {row['p5_mem_available']:.1f}%, "
                             f"seuil = {THRESH_MEM_LOW}%)")

    if pd.notna(row["p95_disk_pused"]) and row["p95_disk_pused"] > THRESH_DISK_HIGH:
        actions.append(f"Étendre le disque au moins de {DISK_STEP_GB} Go")
        explanations.append(f"Disque presque saturé (P95 = {row['p95_disk_pused']:.1f}%, "
                             f"seuil = {THRESH_DISK_HIGH}%)")

    if pd.notna(row["mean_load_avg1"]) and row["mean_load_avg1"] > THRESH_LOAD_HIGH:
        actions.append("Surveiller/répartir la charge (load average élevé)")
        explanations.append(f"Charge système soutenue (moyenne = {row['mean_load_avg1']:.2f}, "
                             f"seuil = {THRESH_LOAD_HIGH})")

    if not actions:
        actions.append("Investiguer manuellement — statut undersized sans cause identifiée")
        explanations.append("Aucun seuil individuel dépassé malgré le statut")

    return " ; ".join(actions), " ; ".join(explanations)


def recommend_oversized(row):
    actions = [f"Réduire l'allocation de minimum {CPU_STEP_VCPU} vCPU",                                         f" Réduire la RAM allouée de {RAM_STEP_GB} Go"]
    explanation = (
        f"Sous-utilisation soutenue sur toutes les métriques : "
        f"CPU P95 = {row['p95_cpu']:.1f}% (seuil < {THRESH_CPU_LOW}%), "
        f"mémoire dispo P5 = {row['p5_mem_available']:.1f}% (seuil > {THRESH_MEM_HIGH}%), "
        f"disque P95 = {row['p95_disk_pused']:.1f}% (seuil < {THRESH_DISK_LOW}%), "
        f"load moyen = {row['mean_load_avg1']:.2f} (seuil < {THRESH_LOAD_LOW})."
    )
    return " ; ".join(actions), explanation


def recommend_good(row):
    return "Aucune action requise", "Métriques stables dans les seuils normaux sur la fenêtre récente."


def recommend_insufficient_data(row):
    return (
        "Aucune décision prise — attendre plus de données",
        f"Seulement {int(row['n_points'])} point(s) disponible(s) sur la fenêtre récente. "
        f"Ne pas agir sur un échantillon aussi faible."
    )


def recommend_unknown(row):
    return (
        "Vérifier la remontée des métriques",
        "Une ou plusieurs métriques sont absentes sur la fenêtre récente — "
        "vérifier la configuration Zabbix ou la connectivité de l'agent."
    )


STATUS_HANDLERS = {
    "undersized": recommend_undersized,
    "oversized": recommend_oversized,
    "good": recommend_good,
    "insufficient_data": recommend_insufficient_data,
    "unknown": recommend_unknown,
}


def generate_recommendations(df):
    classification_ids = []
    actions = []
    explanations = []

    for _, row in df.iterrows():
        handler = STATUS_HANDLERS.get(row["status"])
        if handler is None:
            action, explanation = "Statut non reconnu", f"Statut inattendu : {row['status']}"
        else:
            action, explanation = handler(row)

        classification_ids.append(row["id"])
        actions.append(action)
        explanations.append(explanation)

    return pd.DataFrame({
        "classification_id": classification_ids,
        "recommended_action": actions,
        "recommendation_explanation": explanations,
    })


def save_recommendations_to_db(df):
    if df.empty:
        print("Rien à insérer.")
        return

    conn = get_connection()
    cur = conn.cursor()

    rows = list(df[["classification_id", "recommended_action", "recommendation_explanation"]]
                .itertuples(index=False, name=None))

    execute_values(
        cur,
        """
        INSERT INTO recommendations (classification_id, recommended_action, recommendation_explanation)
        VALUES %s
        """,
        rows,
        page_size=1000,
    )

    conn.commit()
    print(f"{len(rows)} recommandation(s) insérée(s) dans la table 'recommendations'")

    cur.close()
    conn.close()


if __name__ == "__main__":
    df = load_unrecommended_classifications()

    if df.empty:
        print("Aucune nouvelle classification à traiter.")
    else:
        recommendations = generate_recommendations(df)

        merged = df.merge(recommendations, left_on="id", right_on="classification_id")
        print("\n=== Recommandations ===")
        print(merged[["host", "host_session_id", "status", "recommended_action"]].to_string(index=False))

        save_recommendations_to_db(recommendations)