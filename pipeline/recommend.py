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

# ---------------- formule proportionnelle ----------------
# nouvelle_capacité = capacité_actuelle × (utilisation_actuelle / cible_confortable)

CPU_TARGET_UTIL = 65       # % d'utilisation CPU visé après ajustement
MEM_TARGET_USED = 60       # % d'utilisation mémoire visé (100 - mem_available cible)
DISK_TARGET_UTIL = 60      # % d'occupation disque visé

BYTES_PER_GB = 1024 ** 3


def load_host_capacity():
    """Capacité de référence par host (vCPU/RAM) — nécessaire car nos métriques
    ne donnent que des pourcentages d'utilisation, pas la capacité allouée.
    Le disque n'a pas besoin de cette table : il se recalcule exactement à
    partir de disk_used_bytes / disk_pused (voir compute_disk_capacity_gb)."""
    engine = get_engine()
    df = pd.read_sql("SELECT host, vcpu_total, ram_total_gb FROM host_capacity", engine)
    return {row.host: (row.vcpu_total, row.ram_total_gb) for row in df.itertuples()}


def compute_disk_capacity_gb(row):
    """Capacité disque totale exacte, déduite de last_disk_used_bytes et
    p95_disk_pused (aucune table de référence nécessaire pour cette métrique)."""
    if pd.isna(row.get("last_disk_used_bytes")) or pd.isna(row.get("p95_disk_pused")) or row["p95_disk_pused"] <= 0:
        return None
    return (row["last_disk_used_bytes"] / (row["p95_disk_pused"] / 100)) / BYTES_PER_GB


def load_unrecommended_classifications():
    engine = get_engine()
    df = pd.read_sql("""
        SELECT c.id, c.host, c.host_session_id, c.status, c.reason,
               c.p95_cpu, c.p5_mem_available, c.p95_disk_pused, c.mean_load_avg1,
               c.last_disk_used_bytes, c.n_points, c.n_points_full_session
        FROM classifications c
        LEFT JOIN recommendations r ON r.classification_id = c.id
        WHERE r.id IS NULL
        ORDER BY c.host, c.host_session_id
    """, engine)
    print(f"{len(df)} classification(s) sans recommandation à traiter")
    return df


def recommend_undersized(row, capacity):
    actions = []
    explanations = []
    vcpu_total, ram_total_gb = capacity.get(row["host"], (None, None))

    if pd.notna(row["p95_cpu"]) and row["p95_cpu"] > THRESH_CPU_HIGH:
        if vcpu_total:
            new_vcpu = max(vcpu_total + 1, -(-int(vcpu_total * (row["p95_cpu"] / CPU_TARGET_UTIL))))  # ceil
            actions.append(f"Increase vCPU from {vcpu_total} to {new_vcpu} (+{new_vcpu - vcpu_total})")
        else:
            actions.append("Increase vCPU allocation (capacité de référence inconnue pour ce host)")
        explanations.append(f"CPU satured (P95 = {row['p95_cpu']:.1f}%, threshold = {THRESH_CPU_HIGH}%)")

    if pd.notna(row["p5_mem_available"]) and row["p5_mem_available"] < THRESH_MEM_LOW:
        if ram_total_gb:
            used_ratio = (100 - row["p5_mem_available"]) / MEM_TARGET_USED
            new_ram = max(ram_total_gb + 1, -(-int(ram_total_gb * used_ratio)))
            actions.append(f"Increase RAM from {ram_total_gb:.0f} GB to {new_ram} GB (+{new_ram - ram_total_gb:.0f})")
        else:
            actions.append("Increase RAM allocation (capacité de référence inconnue pour ce host)")
        explanations.append(f"Critical available memory (P5 = {row['p5_mem_available']:.1f}%, "
                             f"threshold = {THRESH_MEM_LOW}%)")

    if pd.notna(row["p95_disk_pused"]) and row["p95_disk_pused"] > THRESH_DISK_HIGH:
        disk_total_gb = compute_disk_capacity_gb(row)
        if disk_total_gb:
            new_disk = -(-int(disk_total_gb * (row["p95_disk_pused"] / DISK_TARGET_UTIL)))
            actions.append(f"Extend disk from {disk_total_gb:.0f} GB to {new_disk} GB "
                            f"(+{new_disk - disk_total_gb:.0f})")
        else:
            actions.append("Extend disk space (capacité disque non calculable)")
        explanations.append(f"Disk almost full(P95 = {row['p95_disk_pused']:.1f}%, "
                             f"threshold = {THRESH_DISK_HIGH}%)")

    if pd.notna(row["mean_load_avg1"]) and row["mean_load_avg1"] > THRESH_LOAD_HIGH:
        actions.append("Monitor/distribute the load (high load average)")
        explanations.append(f"Sustained system load (average = {row['mean_load_avg1']:.2f}, "
                             f"threshold = {THRESH_LOAD_HIGH})")
    if not actions:
        actions.append("Investigate manually — undersized status with no identified cause")
        explanations.append("No individual threshold exceeded, despite the status.")

    return " ; ".join(actions), " ; ".join(explanations)


def recommend_oversized(row, capacity):
    actions = []
    vcpu_total, ram_total_gb = capacity.get(row["host"], (None, None))

    if vcpu_total and pd.notna(row["p95_cpu"]) and row["p95_cpu"] > 0:
        new_vcpu = max(1, round(vcpu_total * (row["p95_cpu"] / CPU_TARGET_UTIL)))
        if new_vcpu < vcpu_total:
            actions.append(f"Reduce vCPU from {vcpu_total} to {new_vcpu} (-{vcpu_total - new_vcpu})")

    if ram_total_gb and pd.notna(row["p5_mem_available"]):
        used_ratio = max((100 - row["p5_mem_available"]) / MEM_TARGET_USED, 0.05)
        new_ram = max(1, round(ram_total_gb * used_ratio))
        if new_ram < ram_total_gb:
            actions.append(f"Reduce RAM from {ram_total_gb:.0f} GB to {new_ram} GB "
                            f"(-{ram_total_gb - new_ram:.0f})")

    if not actions:
        actions.append("Reduce allocation (reference capacity unavailable for a precise calculation)")

    explanation = (
        f"Sustained underutilization across all metrics: "
        f"CPU P95 = {row['p95_cpu']:.1f}% (threshold < {THRESH_CPU_LOW}%), "
        f"available memory P5 = {row['p5_mem_available']:.1f}% (threshold > {THRESH_MEM_HIGH}%), "
        f"disk P95 = {row['p95_disk_pused']:.1f}% (threshold < {THRESH_DISK_LOW}%), "
        f"mean load = {row['mean_load_avg1']:.2f} (threshold < {THRESH_LOAD_LOW})."
    )
    return " ; ".join(actions), explanation


def recommend_good(row):
    return "No action required", "Metrics stable within normal thresholds over the recent window."


def recommend_insufficient_data(row):
    return (
        "No decision made — awaiting further data",
        f"Only {int(row['n_points'])} point(s) available in the recent window. "
        f"Do not act on such a small sample."
    )


def recommend_unknown(row):
    return (
        "Check metric reporting",
        "One or more metrics are missing for the recent time window — "
        "check the Zabbix configuration or agent connectivity."
    )


STATUS_HANDLERS = {
    "undersized": recommend_undersized,
    "oversized": recommend_oversized,
    "good": recommend_good,
    "insufficient_data": recommend_insufficient_data,
    "unknown": recommend_unknown,
}

# Handlers qui ont besoin de la capacité de référence (formule proportionnelle)
HANDLERS_NEEDING_CAPACITY = {"undersized", "oversized"}


def generate_recommendations(df, capacity):
    classification_ids = []
    actions = []
    explanations = []

    for _, row in df.iterrows():
        handler = STATUS_HANDLERS.get(row["status"])
        if handler is None:
            action, explanation = "Unknown Statut ", f"Statut inattendu : {row['status']}"
        elif row["status"] in HANDLERS_NEEDING_CAPACITY:
            action, explanation = handler(row, capacity)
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
        capacity = load_host_capacity()
        recommendations = generate_recommendations(df, capacity)

        merged = df.merge(recommendations, left_on="id", right_on="classification_id")
        print("\n=== Recommandations ===")
        print(merged[["host", "host_session_id", "status", "recommended_action"]].to_string(index=False))

        save_recommendations_to_db(recommendations)