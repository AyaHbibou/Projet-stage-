"""
Traduit les résultats structurés de forecast.py (forecast_status, metric_name,
trend_slope, r_squared) en un libellé lisible, une justification et une
recommandation -- conforme au tableau d'exemple du cahier des charges
(colonnes Forecast Status / Reason / Recommendation).

Suit le même principe que recommend.py : ne traite que les prévisions qui
n'ont pas encore de recommandation associée (append-only, traçabilité
conservée via forecast_id).
"""
import pandas as pd
from datetime import date
from psycopg2.extras import execute_values

from db import get_connection, get_engine
from recommend import (
    load_host_capacity, compute_disk_capacity_gb,
    CPU_TARGET_UTIL, MEM_TARGET_USED, DISK_TARGET_UTIL,
)
from forecast import FORECAST_METRICS, CRITICAL_METRICS

METRIC_LABELS = {
    "cpu_util": "CPU usage",
    "mem_available": "Available memory",
    "disk_pused": "Disk usage",
    "load_avg1": "System load",
}


def load_unrecommended_forecasts():
    """Jointure avec latest_classification_per_host pour récupérer
    last_disk_used_bytes/p95_disk_pused -- nécessaires au calcul proportionnel
    de la capacité disque (même logique que dans recommend.py)."""
    engine = get_engine()
    df = pd.read_sql("""
        SELECT f.id, f.host, f.forecast_status, f.predicted_risk_date,
               f.trend_slope, f.metric_name, f.r_squared,
               c.last_disk_used_bytes, c.p95_disk_pused
        FROM forecasts f
        LEFT JOIN forecast_recommendations fr ON fr.forecast_id = f.id
        LEFT JOIN latest_classification_per_host c ON c.host = f.host
        WHERE fr.id IS NULL
        ORDER BY f.host
    """, engine)
    print(f"{len(df)} prévision(s) sans recommandation à traiter")
    return df


def _ceil(x):
    return -(-int(x))


def compute_future_capacity_action(row, threshold_value, capacity):
    """Dimensionne pour absorber le SEUIL (pas le niveau actuel) -- c'est la
    différence clé avec recommend.py : on prépare la machine pour l'état
    qu'elle atteindra au moment du risque prédit, pas pour son état présent."""
    host = row["host"]
    metric_name = row["metric_name"]
    vcpu_total, ram_total_gb = capacity.get(host, (None, None))

    if metric_name == "cpu_util":
        if vcpu_total:
            new_vcpu = max(vcpu_total + 1, _ceil(vcpu_total * (threshold_value / CPU_TARGET_UTIL)))
            return f"Increase vCPU from {vcpu_total} to {new_vcpu} (+{new_vcpu - vcpu_total})"
        return "Increase vCPU allocation (capacité de référence inconnue pour ce host)"

    elif metric_name == "mem_available":
        if ram_total_gb:
            used_ratio = (100 - threshold_value) / MEM_TARGET_USED
            new_ram = max(ram_total_gb + 1, _ceil(ram_total_gb * used_ratio))
            return f"Increase RAM from {ram_total_gb:.0f} GB to {new_ram} GB (+{new_ram - ram_total_gb:.0f})"
        return "Increase RAM allocation (capacité de référence inconnue pour ce host)"

    elif metric_name == "disk_pused":
        disk_total_gb = compute_disk_capacity_gb(row)
        if disk_total_gb:
            new_disk = _ceil(disk_total_gb * (threshold_value / DISK_TARGET_UTIL))
            return f"Extend disk from {disk_total_gb:.0f} GB to {new_disk} GB (+{new_disk - disk_total_gb:.0f})"
        return "Extend disk space (capacité disque non calculable)"

    else:  # load_avg1 -- pas une ressource allouable directement
        return "Investigate and redistribute load before the predicted date"


def _days_until(risk_date):
    if pd.isna(risk_date):
        return None
    return max((risk_date - date.today()).days, 0)


def _trend_sentence(row):
    """Phrase de justification commune aux statuts avec une métrique/pente
    calculée (risk_detected, critical_soon)."""
    label = METRIC_LABELS.get(row["metric_name"], row["metric_name"])
    direction = "increasing" if row["trend_slope"] > 0 else "decreasing"
    return (f"{label} is {direction} "
            f"({abs(row['trend_slope']):.2f} unit/day, "
            f"trend reliability R\u00b2={row['r_squared']:.2f}).")


def handle_risk_detected(row, capacity):
    """Machine actuellement 'good', tendance vers un seuil critique détectée.
    On dimensionne pour absorber le SEUIL NORMAL (FORECAST_METRICS) -- objectif :
    que la machine n'atteigne jamais réellement ce seuil."""
    days = _days_until(row["predicted_risk_date"])
    label = "May become undersized"
    reason = _trend_sentence(row)
    threshold_value = FORECAST_METRICS[row["metric_name"]]["threshold"]
    action = compute_future_capacity_action(row, threshold_value, capacity)

    urgency = "Plan a resize soon" if (days is not None and days <= 7) else "Monitor and plan ahead"
    recommendation = f"{urgency}: {action.lower()}."
    return label, reason, recommendation


def handle_critical_soon(row, capacity):
    """Machine déjà 'undersized', qui continue de s'aggraver. On dimensionne
    pour absorber le SEUIL CRITIQUE (CRITICAL_METRICS), plus sévère que le
    seuil normal -- reflète l'urgence plus grande de ce cas."""
    days = _days_until(row["predicted_risk_date"])
    label = f"Critical in {days} days" if days is not None else "Critical soon"
    reason = _trend_sentence(row)
    threshold_value = CRITICAL_METRICS[row["metric_name"]]["threshold"]
    action = compute_future_capacity_action(row, threshold_value, capacity)
    recommendation = f"Urgent: {action.lower()} before the predicted date."
    return label, reason, recommendation


def handle_stable(row):
    return "Good", "Metrics stable, no significant trend detected.", "No action required."


def handle_still_undersized(row):
    label = "Still undersized"
    reason = "No significant worsening trend detected on top of the current undersized state."
    recommendation = "Resize recommended (persistent undersizing, not worsening further)."
    return label, reason, recommendation


def handle_still_oversized(row):
    label = "Still oversized"
    reason = "Resource usage remains low and stable; no recovery trend detected."
    recommendation = "Consider reducing allocated resources when convenient."
    return label, reason, recommendation


def handle_insufficient_data(row):
    label = "Not enough data"
    reason = "Insufficient historical data to compute a reliable trend."
    recommendation = "Wait for more monitoring data before drawing conclusions."
    return label, reason, recommendation


STATUS_HANDLERS = {
    "risk_detected": handle_risk_detected,
    "critical_soon": handle_critical_soon,
    "stable": handle_stable,
    "still_undersized": handle_still_undersized,
    "still_oversized": handle_still_oversized,
    "forecast_insufficient_data": handle_insufficient_data,
}

# Handlers qui ont besoin de la capacité de référence (formule proportionnelle)
HANDLERS_NEEDING_CAPACITY = {"risk_detected", "critical_soon"}


def generate_forecast_recommendations(df, capacity):
    forecast_ids, labels, reasons, recommendations = [], [], [], []

    for _, row in df.iterrows():
        handler = STATUS_HANDLERS.get(row["forecast_status"], handle_insufficient_data)
        if row["forecast_status"] in HANDLERS_NEEDING_CAPACITY:
            label, reason, recommendation = handler(row, capacity)
        else:
            label, reason, recommendation = handler(row)

        forecast_ids.append(row["id"])
        labels.append(label)
        reasons.append(reason)
        recommendations.append(recommendation)

    return pd.DataFrame({
        "forecast_id": forecast_ids,
        "forecast_label": labels,
        "reason": reasons,
        "recommendation": recommendations,
    })


def save_forecast_recommendations_to_db(df):
    if df.empty:
        print("Rien à insérer.")
        return

    conn = get_connection()
    cur = conn.cursor()

    rows = list(df[["forecast_id", "forecast_label", "reason", "recommendation"]]
                .itertuples(index=False, name=None))

    execute_values(
        cur,
        """
        INSERT INTO forecast_recommendations (forecast_id, forecast_label, reason, recommendation)
        VALUES %s
        """,
        rows,
        page_size=500,
    )

    conn.commit()
    print(f"{len(rows)} recommandation(s) de prévision insérée(s)")

    cur.close()
    conn.close()


if __name__ == "__main__":
    df = load_unrecommended_forecasts()

    if df.empty:
        print("Aucune nouvelle prévision à traiter.")
    else:
        capacity = load_host_capacity()
        recommendations = generate_forecast_recommendations(df,capacity)

        merged = df.merge(recommendations, left_on="id", right_on="forecast_id")
        print("\n=== Recommandations de prévision ===")
        print(merged[["host", "forecast_status", "forecast_label", "reason", "recommendation"]]
              .to_string(index=False))

        save_forecast_recommendations_to_db(recommendations)