"""
Script de vérification ponctuelle : isole les points de docker-host-03
générés APRES le rebuild du profil oversized recalibré, pour valider le fix
sans attendre qu'une session propre (100% post-fix) se forme naturellement.

A lancer depuis le dossier pipeline/ avec le meme environnement que
extract.py / clean.py / classify.py.
"""
import pandas as pd
import glob
import os
from datetime import datetime, timezone

from config import CLEAN_OUTPUT_DIR

# Timestamp du rebuild confirmé dans les logs docker-compose :
# "2026-07-13 11:35:54,077 [INFO] Etat precedent recharge..."
# Ajuste cette valeur si besoin (heure locale -> UTC selon le fuseau des logs)
REBUILD_DATETIME_LOCAL = datetime(2026, 7, 13, 11, 35, 54)  # heure du log
REBUILD_TIMESTAMP_UNIX = int(REBUILD_DATETIME_LOCAL.replace(tzinfo=timezone.utc).timestamp())

HOST = "docker-host-03"

THRESH_CPU_LOW = 15
THRESH_MEM_HIGH = 70
THRESH_DISK_LOW = 25
THRESH_LOAD_LOW = 0.5


def load_latest_clean():
    files = glob.glob(os.path.join(CLEAN_OUTPUT_DIR, "clean_data_*.csv"))
    files = [f for f in files if "wide" not in os.path.basename(f)]
    latest = max(files, key=os.path.getctime)
    print(f"Chargement de : {latest}")
    return pd.read_csv(latest)


def main():
    df = load_latest_clean()
    df = df[(df["host"] == HOST) & (df["is_valid"] == True)]

    before = df[df["timestamp_unix"] < REBUILD_TIMESTAMP_UNIX]
    after = df[df["timestamp_unix"] >= REBUILD_TIMESTAMP_UNIX]

    print(f"\nPoints AVANT rebuild : {before['timestamp_unix'].nunique()} timestamps uniques")
    print(f"Points APRES rebuild : {after['timestamp_unix'].nunique()} timestamps uniques")

    for label, subset in [("AVANT", before), ("APRES", after)]:
        cpu = subset[subset["metric_name"] == "cpu_util"]["value"]
        mem = subset[subset["metric_name"] == "mem_available"]["value"]
        disk = subset[subset["metric_name"] == "disk_pused"]["value"]
        load = subset[subset["metric_name"] == "load_avg1"]["value"]

        if cpu.empty:
            print(f"\n[{label}] Pas de données")
            continue

        p95_cpu = cpu.quantile(0.95)
        p5_mem = mem.quantile(0.05)
        p95_disk = disk.quantile(0.95)
        mean_load = load.mean()

        is_oversized = (p95_cpu < THRESH_CPU_LOW and p5_mem > THRESH_MEM_HIGH
                         and p95_disk < THRESH_DISK_LOW and mean_load < THRESH_LOAD_LOW)

        print(f"\n[{label}] n={len(cpu)} points cpu")
        print(f"  P95 CPU        = {p95_cpu:.2f}  (seuil < {THRESH_CPU_LOW})")
        print(f"  P5 mem dispo   = {p5_mem:.2f}  (seuil > {THRESH_MEM_HIGH})")
        print(f"  P95 disk       = {p95_disk:.2f}  (seuil < {THRESH_DISK_LOW})")
        print(f"  mean load      = {mean_load:.2f}  (seuil < {THRESH_LOAD_LOW})")
        print(f"  -> oversized stable : {is_oversized}")


if __name__ == "__main__":
    main()