"""
Module de forecasting : détecte les machines actuellement "good" mais dont
la tendance de consommation (régression linéaire sur 7-15 jours) laisse
présager un dépassement de seuil dans le futur.

Logique (voir explications données étape par étape) :
1. Ne traite QUE les hosts dont le statut actuel (classify.py) est "good".
2. Pour chaque métrique, calcule une régression linéaire sur les points
   récents (fenêtre adaptative 7-15 jours).
3. Filtre le bruit : pente minimale + R² minimal avant de considérer une
   tendance comme significative.
4. Si tendance significative ET dirigée vers le seuil critique -> calcule
   une date de risque prédite.
5. Garde, par host, la métrique dont le risque est le plus proche dans le
   temps (la plus "urgente").
"""
import numpy as np
import pandas as pd
from datetime import date, timedelta
from psycopg2.extras import execute_values

from db import get_connection, get_engine

FORECAST_MIN_DAYS = 2     # historique minimum requis pour oser une régression
FORECAST_MAX_DAYS = 3     # fenêtre glissante maximale (cohérent avec DEFAULT_LOOKBACK_HOURS)
MIN_POINTS_FOR_REGRESSION = 20

R2_MIN = 0.5                # fiabilité minimale de la régression (0 à 1)
MAX_HORIZON_DAYS = 90       # au-delà, la prédiction n'est plus jugée exploitable

# Seuil critique + pente minimale (magnitude/jour) pour juger une tendance
# "significative" plutôt que du simple bruit, par métrique.
FORECAST_METRICS = {
    "cpu_util":       {"threshold": 80, "min_slope_per_day": 0.5},
    "mem_available":  {"threshold": 20, "min_slope_per_day": 0.5},
    "disk_pused":     {"threshold": 85, "min_slope_per_day": 0.3},
    "load_avg1":      {"threshold": 4,  "min_slope_per_day": 0.1},
}


def get_good_hosts():
    """Ne récupère que les hosts dont le DERNIER statut connu est "good" —
    inutile de prévoir un risque futur pour une machine déjà en crise."""
    engine = get_engine()
    df = pd.read_sql(
        "SELECT host FROM latest_classification_per_host WHERE status = 'good'",
        engine,
    )
    hosts = df["host"].tolist()
    print(f"{len(hosts)} host(s) actuellement 'good' à analyser : {hosts}")
    return hosts


def load_recent_metric(host, metric_name):
    """Charge les points valides des FORECAST_MAX_DAYS derniers jours pour
    un host/métrique donné, depuis metrics_raw (is_valid désormais calculé
    directement sur cette table, plus de table metrics_clean séparée)."""
    engine = get_engine()
    import time
    cutoff = int(time.time()) - FORECAST_MAX_DAYS * 86400

    df = pd.read_sql(f"""
        SELECT timestamp_unix, value
        FROM metrics_raw
        WHERE host = %(host)s
          AND metric_name = %(metric)s
          AND is_valid = TRUE
          AND timestamp_unix >= %(cutoff)s
        ORDER BY timestamp_unix
    """, engine, params={"host": host, "metric": metric_name, "cutoff": cutoff})

    return df


def compute_regression(df_metric):
    """Régression linéaire avec t=0 fixé au point le plus récent (donc
    l'ordonnée à l'origine = valeur actuelle prédite), t négatif dans le
    passé. Retourne pente (unité/jour), valeur actuelle estimée, et R²."""
    ts = df_metric["timestamp_unix"].values.astype(float)
    values = df_metric["value"].values.astype(float)

    t_days = (ts - ts.max()) / 86400.0

    slope, intercept = np.polyfit(t_days, values, 1)

    y_pred = slope * t_days + intercept
    ss_res = np.sum((values - y_pred) ** 2)
    ss_tot = np.sum((values - values.mean()) ** 2)
    r2 = 1 - ss_res / ss_tot if ss_tot > 0 else 0.0

    return slope, intercept, r2


def evaluate_metric(metric_key, df_metric):
    """Évalue une métrique pour un host : retourne un dict décrivant le
    risque détecté, ou None si pas assez de données/pas de risque significatif."""
    if len(df_metric) < MIN_POINTS_FOR_REGRESSION:
        return None

    span_days = (df_metric["timestamp_unix"].max() - df_metric["timestamp_unix"].min()) / 86400.0
    if span_days < FORECAST_MIN_DAYS:
        return None

    slope, intercept, r2 = compute_regression(df_metric)
    cfg = FORECAST_METRICS[metric_key]

    # Filtre 1 : pente trop faible -> bruit, pas une vraie tendance
    if abs(slope) < cfg["min_slope_per_day"]:
        return {"status": "stable", "metric_name": metric_key, "slope": slope, "r2": r2}

    # Filtre 2 : régression peu fiable -> on ne fait pas confiance à la pente
    if r2 < R2_MIN:
        return {"status": "stable", "metric_name": metric_key, "slope": slope, "r2": r2}

    # t_risk > 0 uniquement si la pente va effectivement VERS le seuil
    # (fonctionne pour les seuils "hauts" comme "bas" sans distinction de
    # signe explicite : l'algèbre s'en charge)
    t_risk_days = (cfg["threshold"] - intercept) / slope

    if t_risk_days <= 0 or t_risk_days > MAX_HORIZON_DAYS:
        return {"status": "stable", "metric_name": metric_key, "slope": slope, "r2": r2}

    risk_date = date.today() + timedelta(days=t_risk_days)
    return {
        "status": "risk_detected",
        "metric_name": metric_key,
        "slope": slope,
        "r2": r2,
        "predicted_risk_date": risk_date,
        "t_risk_days": t_risk_days,
    }


def forecast_host(host):
    """Évalue les 4 métriques d'un host et garde la plus urgente."""
    evaluations = []
    any_data = False

    for metric_key in FORECAST_METRICS:
        df_metric = load_recent_metric(host, metric_key)
        if not df_metric.empty:
            any_data = True
        result = evaluate_metric(metric_key, df_metric)
        if result is not None:
            evaluations.append(result)

    if not any_data or not evaluations:
        return {
            "host": host, "forecast_status": "forecast_insufficient_data",
            "predicted_risk_date": None, "trend_slope": None,
            "metric_name": None, "r_squared": None,
        }

    risks = [e for e in evaluations if e["status"] == "risk_detected"]

    if not risks:
        # Toutes les métriques évaluées sont stables
        return {
            "host": host, "forecast_status": "stable",
            "predicted_risk_date": None, "trend_slope": None,
            "metric_name": None, "r_squared": None,
        }

    worst = min(risks, key=lambda e: e["t_risk_days"])
    return {
        "host": host, "forecast_status": "risk_detected",
        "predicted_risk_date": worst["predicted_risk_date"],
        "trend_slope": round(worst["slope"], 4),
        "metric_name": worst["metric_name"],
        "r_squared": round(worst["r2"], 3),
    }


def save_forecasts_to_db(results):
    conn = get_connection()
    cur = conn.cursor()

    rows = [(r["host"], r["forecast_status"], r["predicted_risk_date"],
              r["trend_slope"], r["metric_name"], r["r_squared"]) for r in results]

    execute_values(
        cur,
        """
        INSERT INTO forecasts (host, forecast_status, predicted_risk_date, trend_slope, metric_name, r_squared)
        VALUES %s
        """,
        rows,
        page_size=100,
    )

    conn.commit()
    print(f"\n{len(rows)} prévision(s) insérée(s) dans la table 'forecasts'")

    cur.close()
    conn.close()


if __name__ == "__main__":
    hosts = get_good_hosts()

    if not hosts:
        print("Aucun host 'good' à analyser pour le moment.")
    else:
        results = [forecast_host(h) for h in hosts]

        print("\n=== Résultats du forecasting ===")
        for r in results:
            print(f"{r['host']:<20} status={r['forecast_status']:<25} "
                  f"metric={str(r['metric_name']):<15} "
                  f"risk_date={r['predicted_risk_date']} "
                  f"slope={r['trend_slope']} r2={r['r_squared']}")

        save_forecasts_to_db(results)