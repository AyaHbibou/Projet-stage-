import pandas as pd
import numpy as np

from db import get_connection, get_engine

CLASSIFICATION_WINDOW_HOURS = 24
MIN_POINTS_PER_SESSION = 10

THRESH_CPU_HIGH = 80
THRESH_MEM_LOW = 20
THRESH_DISK_HIGH = 85
THRESH_LOAD_HIGH = 4

THRESH_CPU_LOW = 15
THRESH_MEM_HIGH = 70
THRESH_DISK_LOW = 25
THRESH_LOAD_LOW = 0.5


def load_clean_data():
    engine = get_engine()
    df = pd.read_sql("""
        SELECT host, metric_key, metric_name, timestamp_unix, value,
               is_valid, host_session_id
        FROM metrics_raw
        WHERE is_valid = TRUE AND host_session_id IS NOT NULL
    """, engine)
    print(f"{len(df)} lignes valides chargées depuis metrics_raw")
    return df


def pivot_to_wide(df):
    wide = df.pivot_table(
        index=["host", "host_session_id", "timestamp_unix"],
        columns="metric_name",
        values="value",
        aggfunc="first"
    ).reset_index()
    return wide


def restrict_to_recent_window(group):
    end_time = group["timestamp_unix"].max()
    window_start = end_time - CLASSIFICATION_WINDOW_HOURS * 3600
    return group[group["timestamp_unix"] >= window_start]


def classify_session(group):
    full_n_points = len(group)
    group = restrict_to_recent_window(group)

    if len(group) < MIN_POINTS_PER_SESSION:
        return pd.Series({
            "status": "insufficient_data",
            "reason": f"Seulement {len(group)} point(s) sur la fenêtre récente "
                      f"(minimum requis : {MIN_POINTS_PER_SESSION}) — probablement "
                      f"une coupure courte du conteneur/laptop.",
            "p95_cpu": np.nan,
            "p5_mem_available": np.nan,
            "p95_disk_pused": np.nan,
            "mean_load_avg1": np.nan,
            "last_disk_used_bytes": np.nan,
            "n_points": len(group),
            "n_points_full_session": full_n_points,
            "start_time": group["timestamp_unix"].min() if len(group) else np.nan,
            "end_time": group["timestamp_unix"].max() if len(group) else np.nan,
        })

    metrics = ["cpu_util", "mem_available", "disk_pused", "disk_used_bytes", "load_avg1"]
    missing = [m for m in metrics if m not in group.columns or group[m].dropna().empty]
    if missing:
        return pd.Series({
            "status": "unknown",
            "reason": f"Métrique(s) manquante(s) sur la fenêtre récente : {missing}",
            "p95_cpu": np.nan,
            "p5_mem_available": np.nan,
            "p95_disk_pused": np.nan,
            "mean_load_avg1": np.nan,
            "last_disk_used_bytes": np.nan,
            "n_points": len(group),
            "n_points_full_session": full_n_points,
            "start_time": group["timestamp_unix"].min() if len(group) else np.nan,
            "end_time": group["timestamp_unix"].max() if len(group) else np.nan,
        })

    p95_cpu = np.nanpercentile(group["cpu_util"], 95)
    p5_mem = np.nanpercentile(group["mem_available"], 5)
    p95_disk = np.nanpercentile(group["disk_pused"], 95)
    mean_load = np.nanmean(group["load_avg1"])
    # Valeur brute la plus récente (pas un percentile) : sert à recalculer
    # la capacité disque totale dans recommend.py (capacité = used/pused%),
    # donc on veut le point le plus actuel, pas une statistique agrégée.
    last_disk_used_bytes = group["disk_used_bytes"].dropna().iloc[-1]

    reasons = []
    undersized = False
    oversized = False

    if p95_cpu > THRESH_CPU_HIGH:
        undersized = True
        reasons.append(f"P95 CPU {p95_cpu:.1f}% > {THRESH_CPU_HIGH}%")
    if p5_mem < THRESH_MEM_LOW:
        undersized = True
        reasons.append(f"P5 mémoire dispo {p5_mem:.1f}% < {THRESH_MEM_LOW}%")
    if p95_disk > THRESH_DISK_HIGH:
        undersized = True
        reasons.append(f"P95 disque {p95_disk:.1f}% > {THRESH_DISK_HIGH}%")
    if mean_load > THRESH_LOAD_HIGH:
        undersized = True
        reasons.append(f"Load moyen {mean_load:.2f} > {THRESH_LOAD_HIGH}")

    if not undersized:
        if (p95_cpu < THRESH_CPU_LOW and p5_mem > THRESH_MEM_HIGH
                and p95_disk < THRESH_DISK_LOW and mean_load < THRESH_LOAD_LOW):
            oversized = True
            reasons.append(
                f"CPU P95 {p95_cpu:.1f}%, mémoire dispo P5 {p5_mem:.1f}%, "
                f"disque P95 {p95_disk:.1f}%, load {mean_load:.2f} — tous sous seuils bas"
            )

    if undersized:
        status = "undersized"
    elif oversized:
        status = "oversized"
    else:
        status = "good"
        reasons.append("Métriques stables dans les seuils normaux")

    return pd.Series({
        "status": status,
        "reason": "; ".join(reasons),
        "p95_cpu": round(p95_cpu, 2),
        "p5_mem_available": round(p5_mem, 2),
        "p95_disk_pused": round(p95_disk, 2),
        "mean_load_avg1": round(mean_load, 2),
        "last_disk_used_bytes": last_disk_used_bytes,
        "n_points": len(group),
        "n_points_full_session": full_n_points,
        "start_time": group["timestamp_unix"].min(),
        "end_time": group["timestamp_unix"].max(),
    })


def classify_all(wide_df):
    results = wide_df.groupby(["host", "host_session_id"]).apply(
        classify_session, include_groups=False
    )
    results = results.reset_index()
    return results


def save_classifications_to_db(df):
    conn = get_connection()
    cur = conn.cursor()

    cols = ["host", "host_session_id", "status", "reason", "p95_cpu",
            "p5_mem_available", "p95_disk_pused", "mean_load_avg1", "last_disk_used_bytes",
            "n_points", "n_points_full_session", "start_time", "end_time"]

    df_to_insert = df[cols].copy()
    df_to_insert = df_to_insert.astype(object).where(pd.notna(df_to_insert), None)

    from psycopg2.extras import execute_values
    rows = list(df_to_insert.itertuples(index=False, name=None))

    execute_values(
        cur,
        f"""
        INSERT INTO classifications ({', '.join(cols)})
        VALUES %s
        """,
        rows,
        page_size=1000,
    )

    conn.commit()
    print(f"{len(rows)} classifications insérées dans la table 'classifications'")

    cur.close()
    conn.close()


if __name__ == "__main__":
    df = load_clean_data()
    wide = pivot_to_wide(df)
    results = classify_all(wide)

    print("\n=== Résultats de classification ===")
    print(results[["host", "host_session_id", "status", "n_points", "n_points_full_session",
                    "p95_cpu", "p5_mem_available", "p95_disk_pused", "mean_load_avg1"]]
          .to_string(index=False))

    save_classifications_to_db(results)