"""
Diagnostic : affiche pour chaque host/métrique le span de données disponible,
la pente brute, et le R², SANS appliquer les filtres de forecast.py — pour
comprendre si "stable" reflète une vraie stabilité ou un artefact de la
fenêtre trop large par rapport au cycle de rotation des profils.
"""
import numpy as np
import pandas as pd
import time

from forecast import get_hosts_with_status, load_recent_metric, compute_regression, FORECAST_METRICS

hosts = get_hosts_with_status()  # liste de tuples (host, status)

print(f"\n{'Host':<18} {'Statut':<18} {'Métrique':<16} {'N points':<10} {'Span (jours)':<14} {'Pente/jour':<12} {'R²':<8}")
print("-" * 105)

for host, status in hosts:
    for metric_key in FORECAST_METRICS:
        df = load_recent_metric(host, metric_key)
        if df.empty:
            print(f"{host:<18} {status:<18} {metric_key:<16} {'0':<10} {'-':<14} {'-':<12} {'-':<8}")
            continue

        span_days = (df["timestamp_unix"].max() - df["timestamp_unix"].min()) / 86400.0

        if len(df) < 2:
            print(f"{host:<18} {status:<18} {metric_key:<16} {len(df):<10} {span_days:<14.2f} {'-':<12} {'-':<8}")
            continue

        slope, intercept, r2 = compute_regression(df)
        print(f"{host:<18} {status:<18} {metric_key:<16} {len(df):<10} {span_days:<14.2f} {slope:<12.4f} {r2:<8.3f}")