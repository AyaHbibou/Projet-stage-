"""
Script de migration PONCTUEL : importe tout l'historique déjà collecté
(tous les fichiers data/raw/raw_extract_*.csv) dans la table metrics_raw
de PostgreSQL, puis initialise extraction_state pour que extract.py sache
où reprendre l'extraction incrémentale par la suite.

A lancer UNE SEULE FOIS, avant de basculer extract.py en mode incrémental.
Relancer ce script après coup ne pose pas de problème (les doublons sont
ignorés grâce à la clé primaire de metrics_raw), mais c'est inutile.
"""
import glob
import os
import pandas as pd
from psycopg2.extras import execute_values

from config import RAW_OUTPUT_DIR
from db import get_connection


def load_all_raw_csv():
    files = sorted(glob.glob(os.path.join(RAW_OUTPUT_DIR, "raw_extract_*.csv")))
    if not files:
        raise FileNotFoundError(f"Aucun fichier raw_extract_*.csv trouvé dans {RAW_OUTPUT_DIR}")

    print(f"{len(files)} fichier(s) CSV trouvé(s), chargement...")

    frames = []
    for f in files:
        df = pd.read_csv(f)
        frames.append(df)
        print(f"  {f} -> {len(df)} lignes")

    combined = pd.concat(frames, ignore_index=True)

    before = len(combined)
    combined = combined.drop_duplicates(subset=["host", "metric_key", "timestamp_unix"])
    print(f"\nTotal brut : {before} lignes -> {len(combined)} après dédoublonnage "
          f"(chevauchement normal entre extractions successives)")

    return combined


def insert_into_metrics_raw(df):
    conn = get_connection()
    cur = conn.cursor()

    rows = list(df[["host", "metric_key", "metric_name", "timestamp_unix", "value"]].itertuples(
        index=False, name=None
    ))

    print(f"\nInsertion de {len(rows)} lignes dans metrics_raw...")

    execute_values(
        cur,
        """
        INSERT INTO metrics_raw (host, metric_key, metric_name, timestamp_unix, value)
        VALUES %s
        ON CONFLICT (host, metric_key, timestamp_unix) DO NOTHING
        """,
        rows,
        page_size=5000,
    )

    conn.commit()
    print(f"Insertion terminée ({cur.rowcount} lignes affectées lors du dernier batch — "
          f"les doublons déjà en base sont silencieusement ignorés).")

    cur.close()
    conn.close()


def init_extraction_state():
    """Pour chaque (host, metric_key), initialise extraction_state avec le
    timestamp le plus récent déjà en base, pour que extract.py reprenne
    l'extraction incrémentale exactement là où l'historique importé s'arrête."""
    conn = get_connection()
    cur = conn.cursor()

    cur.execute("""
        INSERT INTO extraction_state (host, metric_key, last_extracted_unix)
        SELECT host, metric_key, MAX(timestamp_unix)
        FROM metrics_raw
        GROUP BY host, metric_key
        ON CONFLICT (host, metric_key)
        DO UPDATE SET
            last_extracted_unix = GREATEST(extraction_state.last_extracted_unix, EXCLUDED.last_extracted_unix),
            updated_at = now()
    """)

    conn.commit()

    cur.execute("SELECT host, metric_key, last_extracted_unix FROM extraction_state ORDER BY host, metric_key")
    rows = cur.fetchall()

    print(f"\nextraction_state initialisé pour {len(rows)} couple(s) host/métrique :")
    for host, metric_key, ts in rows:
        print(f"  {host} / {metric_key} -> dernier point importé : {ts}")

    cur.close()
    conn.close()


if __name__ == "__main__":
    df = load_all_raw_csv()
    insert_into_metrics_raw(df)
    init_extraction_state()
    print("\nMigration terminée. extract.py peut maintenant être basculé en mode incrémental.")