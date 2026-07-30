"""
Purge les points trop anciens de metrics_raw, au-delà de ce qu'utilise
réellement le pipeline (classify.py: 24h, forecast.py: 15j max).

Ne touche JAMAIS classifications / recommendations / forecasts.
"""
import time
from db import get_connection

RETENTION_DAYS = 25


def purge_old_data():
    cutoff = int(time.time()) - RETENTION_DAYS * 86400

    conn = get_connection()
    cur = conn.cursor()

    cur.execute("DELETE FROM metrics_raw WHERE timestamp_unix < %s", (cutoff,))
    n_deleted = cur.rowcount

    conn.commit()
    cur.close()
    conn.close()

    print(f"Purge terminée (rétention {RETENTION_DAYS}j) : "
          f"{n_deleted} ligne(s) supprimée(s) de metrics_raw.")
    print("Tables classifications / recommendations / forecasts non affectées.")


if __name__ == "__main__":
    purge_old_data()