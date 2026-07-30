import pandas as pd
import numpy as np
from psycopg2.extras import execute_values

from db import get_connection, get_engine

VALID_RANGES = {
    "cpu_util": (0, 100),
    "mem_available": (0, 100),
    "disk_pused": (0, 100),
    "disk_used_bytes": (0, None),
    "load_avg1": (0, None),
}

GAP_THRESHOLD_SECONDS = 300
CLEAN_WINDOW_DAYS = 20

# FIX (table unique) : is_valid/host_session_id ne sont plus copiés dans une
# table séparée metrics_clean -- ce sont désormais des colonnes de metrics_raw,
# mises à jour en place (UPDATE), puisque clean.py ne fait qu'ANNOTER les
# lignes existantes sans jamais modifier la valeur mesurée elle-même.


def load_recent_raw():
    import time
    cutoff = int(time.time()) - CLEAN_WINDOW_DAYS * 86400

    engine = get_engine()
    df = pd.read_sql("""
        SELECT host, metric_key, metric_name, timestamp_unix, value
        FROM metrics_raw
        WHERE timestamp_unix >= %(cutoff)s
    """, engine, params={"cutoff": cutoff})
    print(f"{len(df)} lignes chargées depuis metrics_raw (fenêtre {CLEAN_WINDOW_DAYS}j)")
    return df


def load_session_anchors():
    """Dernier host_session_id déjà attribué par host/métrique, pour raccorder
    la fenêtre courante à l'historique sans le recharger. On exclut les lignes
    pas encore nettoyées (host_session_id IS NULL, ex: tout juste extraites)."""
    engine = get_engine()
    df = pd.read_sql("""
        SELECT DISTINCT ON (host, metric_key)
            host, metric_key, host_session_id AS last_session_id, timestamp_unix AS last_timestamp
        FROM metrics_raw
        WHERE host_session_id IS NOT NULL
        ORDER BY host, metric_key, timestamp_unix DESC
    """, engine)
    anchors = {
        (row.host, row.metric_key): (row.last_session_id, row.last_timestamp)
        for row in df.itertuples()
    }
    return anchors


def flag_invalid_values(df):
    df["is_valid"] = True

    for metric, (lo, hi) in VALID_RANGES.items():
        mask = df["metric_name"] == metric
        invalid_lo = pd.Series(False, index=df.index)
        invalid_hi = pd.Series(False, index=df.index)

        if lo is not None:
            invalid_lo = mask & (df["value"] < lo)
            df.loc[invalid_lo, "is_valid"] = False
        if hi is not None:
            invalid_hi = mask & (df["value"] > hi)
            df.loc[invalid_hi, "is_valid"] = False

        n_invalid = int(invalid_lo.sum() + invalid_hi.sum())
        if n_invalid > 0:
            print(f"[{metric}] Valeurs hors bornes détectées : {n_invalid} (marquées, non supprimées)")

    return df


def tag_sessions_with_continuity(df, anchors):
    df = df.sort_values(["host", "metric_key", "timestamp_unix"]).reset_index(drop=True)
    df["host_session_id"] = 0

    for (host, metric), group in df.groupby(["host", "metric_key"]):
        idx = group.index
        deltas = group["timestamp_unix"].diff()
        local_session = (deltas > GAP_THRESHOLD_SECONDS).cumsum()

        last_session_id, last_timestamp = anchors.get((host, metric), (None, None))

        if last_session_id is None:
            shift = 0
        else:
            first_new_ts = group["timestamp_unix"].iloc[0]
            gap_with_history = first_new_ts - last_timestamp
            shift = last_session_id if gap_with_history <= GAP_THRESHOLD_SECONDS else last_session_id + 1

        df.loc[idx, "host_session_id"] = local_session.values + shift

    n_sessions_total = df.groupby(["host", "metric_key"])["host_session_id"].nunique().sum()
    print(f"Sessions traitées sur la fenêtre (raccordées à l'historique) : {n_sessions_total}")

    return df


def clean_data(df, anchors):
    df = flag_invalid_values(df)
    df = tag_sessions_with_continuity(df, anchors)
    return df


def update_metrics_raw(df):
    """UPDATE en place (pas d'INSERT) : is_valid et host_session_id viennent
    annoter des lignes qui existent déjà dans metrics_raw depuis extract.py."""
    conn = get_connection()
    cur = conn.cursor()

    rows = list(df[["host", "metric_key", "timestamp_unix",
                     "is_valid", "host_session_id"]].itertuples(index=False, name=None))

    execute_values(
        cur,
        """
        UPDATE metrics_raw AS m
        SET is_valid = v.is_valid,
            host_session_id = v.host_session_id
        FROM (VALUES %s) AS v(host, metric_key, timestamp_unix, is_valid, host_session_id)
        WHERE m.host = v.host
          AND m.metric_key = v.metric_key
          AND m.timestamp_unix = v.timestamp_unix::bigint
        """,
        rows,
        template="(%s, %s, %s::bigint, %s::boolean, %s::integer)",
        page_size=2000,
    )

    conn.commit()
    print(f"{len(rows)} lignes annotées (is_valid, host_session_id) dans metrics_raw")

    cur.close()
    conn.close()


if __name__ == "__main__":
    df = load_recent_raw()
    anchors = load_session_anchors()
    df = clean_data(df, anchors)
    update_metrics_raw(df)