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

# FIX USAGE LAPTOP : inject.py exprime désormais le cycle de dérive en
# HEURES ACTIVES (6h), immunisées aux coupures grâce à active_seconds — mais
# ces 6h actives peuvent être réparties sur plusieurs JOURS CALENDAIRES si
# l'utilisateur n'a que quelques heures d'usage par jour. La fenêtre de
# lecture ci-dessous doit donc rester généreuse en jours calendaires
# (FORECAST_MAX_DAYS) pour capturer tout le cycle actif, même fragmenté sur
# plusieurs sessions, tandis que FORECAST_MIN_DAYS reste bas : le vrai filtre
# anti-bruit reste le couple pente/R² (voir evaluate_metric), pas la
# profondeur calendaire en elle-même.
FORECAST_MIN_DAYS = 0.2    # ~5h de span calendaire minimum (évite les échantillons triviaux)
FORECAST_MAX_DAYS = 5      # marge large pour couvrir un cycle de 6h actives
                           # même très fragmenté sur plusieurs jours
# Valeurs cibles pour un cycle réaliste de 10j (production / démo finale) :
# FORECAST_MIN_DAYS = 7 ; FORECAST_MAX_DAYS = 15
MIN_POINTS_FOR_REGRESSION = 20

R2_MIN = 0.5                # fiabilité minimale de la régression (0 à 1)
MAX_HORIZON_DAYS = 90       # au-delà, la prédiction n'est plus jugée exploitable

# Seuil critique + pente minimale (magnitude/jour) pour juger une tendance
# "significative" plutôt que du simple bruit, par métrique.
# Utilisés pour les machines actuellement "good" -> prédit un risque de
# BASCULER vers undersized/oversized (logique déjà validée).
FORECAST_METRICS = {
    "cpu_util":       {"threshold": 80, "min_slope_per_day": 0.5},
    "mem_available":  {"threshold": 20, "min_slope_per_day": 0.5},
    "disk_pused":     {"threshold": 85, "min_slope_per_day": 0.3},
    "load_avg1":      {"threshold": 4,  "min_slope_per_day": 0.1},
}

# NOUVEAU : seuils "critiques", plus sévères que les seuils normaux ci-dessus.
# Utilisés uniquement pour les machines DÉJÀ undersized -> prédit si la
# situation continue de s'aggraver vers un état encore plus critique
# (cf. cahier des charges, exemple VM-APP-01 : "Critical in 7 days").
CRITICAL_METRICS = {
    "cpu_util":       {"threshold": 95, "min_slope_per_day": 0.3},
    "mem_available":  {"threshold": 5,  "min_slope_per_day": 0.3},
    "disk_pused":     {"threshold": 97, "min_slope_per_day": 0.2},
    "load_avg1":      {"threshold": 8,  "min_slope_per_day": 0.1},
}


def get_hosts_with_status():
    """Récupère TOUS les hosts avec leur dernier statut connu, quel qu'il
    soit -- contrairement à la version précédente qui ne traitait que les
    hosts "good". Conforme au cahier des charges : chaque machine du tableau
    de résultats a une colonne Forecast Status, y compris les machines déjà
    undersized ou oversized (voir exemple section 7)."""
    engine = get_engine()
    df = pd.read_sql(
        "SELECT host, status FROM latest_classification_per_host",
        engine,
    )
    hosts = list(df.itertuples(index=False, name=None))
    print(f"{len(hosts)} host(s) à analyser : {hosts}")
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


def evaluate_metric(metric_key, df_metric, thresholds_config):
    """Évalue une métrique pour un host, contre le jeu de seuils fourni
    (FORECAST_METRICS pour une machine 'good', CRITICAL_METRICS pour une
    machine déjà 'undersized'). Retourne un dict décrivant le risque détecté,
    ou None si pas assez de données/pas de risque significatif."""
    if len(df_metric) < MIN_POINTS_FOR_REGRESSION:
        return None

    span_days = (df_metric["timestamp_unix"].max() - df_metric["timestamp_unix"].min()) / 86400.0
    if span_days < FORECAST_MIN_DAYS:
        return None

    slope, intercept, r2 = compute_regression(df_metric)
    cfg = thresholds_config[metric_key]

    if abs(slope) < cfg["min_slope_per_day"]:
        return {"status": "stable", "metric_name": metric_key, "slope": slope, "r2": r2}

    if r2 < R2_MIN:
        return {"status": "stable", "metric_name": metric_key, "slope": slope, "r2": r2}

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


def _empty_result(host, forecast_status):
    return {
        "host": host, "forecast_status": forecast_status,
        "predicted_risk_date": None, "trend_slope": None,
        "metric_name": None, "r_squared": None,
    }


def _run_regression_scan(host, thresholds_config):
    """Calcule la régression sur les 4 métriques pour un host donné, avec le
    jeu de seuils fourni, et retourne la plus urgente parmi les risques
    détectés (factorisation commune aux cas 'good' et 'undersized')."""
    evaluations = []
    any_data = False

    for metric_key in thresholds_config:
        df_metric = load_recent_metric(host, metric_key)
        if not df_metric.empty:
            any_data = True
        result = evaluate_metric(metric_key, df_metric, thresholds_config)
        if result is not None:
            evaluations.append(result)

    if not any_data or not evaluations:
        return None, False  # (worst, any_data trouvée)

    risks = [e for e in evaluations if e["status"] == "risk_detected"]
    if not risks:
        return None, True

    worst = min(risks, key=lambda e: e["t_risk_days"])
    return worst, True


def forecast_host(host, current_status):
    """Dispatch selon le statut ACTUEL de la machine (classify.py), conforme
    au cahier des charges : chaque machine reçoit un Forecast Status, avec
    une interprétation différente selon qu'elle est déjà en crise ou non
    (voir exemple section 7 : VM-APP-01 déjà undersized -> 'Critical in 7
    days', VM-DB-01 déjà oversized -> 'Still oversized')."""

    if current_status == "good":
        worst, any_data = _run_regression_scan(host, FORECAST_METRICS)
        if not any_data:
            return _empty_result(host, "forecast_insufficient_data")
        if worst is None:
            return _empty_result(host, "stable")
        return {
            "host": host, "forecast_status": "risk_detected",
            "predicted_risk_date": worst["predicted_risk_date"],
            "trend_slope": round(worst["slope"], 4),
            "metric_name": worst["metric_name"],
            "r_squared": round(worst["r2"], 3),
        }

    elif current_status == "undersized":
        # La machine est déjà en crise -> on ne prédit plus "va-t-elle
        # devenir undersized" (déjà le cas), mais "la situation empire-t-elle
        # vers un seuil encore plus critique" (cf. VM-APP-01 du cahier des charges)
        worst, any_data = _run_regression_scan(host, CRITICAL_METRICS)
        if not any_data:
            return _empty_result(host, "forecast_insufficient_data")
        if worst is None:
            return _empty_result(host, "still_undersized")
        return {
            "host": host, "forecast_status": "critical_soon",
            "predicted_risk_date": worst["predicted_risk_date"],
            "trend_slope": round(worst["slope"], 4),
            "metric_name": worst["metric_name"],
            "r_squared": round(worst["r2"], 3),
        }

    elif current_status == "oversized":
        # Pas de notion d'urgence pour une machine sur-dimensionnée : le
        # cahier des charges illustre ce cas par un simple statu quo
        # (VM-DB-01 -> "Still oversized", "No risk detected"), sans régression
        # nécessaire -- le gaspillage de ressources n'est pas une menace
        # temporelle comme la saturation.
        return _empty_result(host, "still_oversized")

    else:
        # insufficient_data / unknown : pas de base fiable pour prévoir quoi que ce soit
        return _empty_result(host, "forecast_insufficient_data")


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
    hosts = get_hosts_with_status()

    if not hosts:
        print("Aucun host à analyser pour le moment.")
    else:
        results = [forecast_host(host, status) for host, status in hosts]

        print("\n=== Résultats du forecasting ===")
        for r in results:
            print(f"{r['host']:<20} status={r['forecast_status']:<25} "
                  f"metric={str(r['metric_name']):<15} "
                  f"risk_date={r['predicted_risk_date']} "
                  f"slope={r['trend_slope']} r2={r['r_squared']}")

        save_forecasts_to_db(results)