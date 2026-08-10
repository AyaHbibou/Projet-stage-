from pyzabbix import ZabbixMetric, ZabbixSender
import numpy as np
import time
import random
import logging
import csv
import os
import json
import requests
from datetime import datetime

# ---------------- CONFIG ----------------

ZABBIX_SERVER = "zabbix-server"        # trapper (envoi des métriques)
ZABBIX_PORT = 10051

# NOUVEAU : accès à l'API Zabbix (JSON-RPC) pour la découverte dynamique des
# hosts, en plus du trapper utilisé pour l'envoi. A définir dans docker-compose
# (mêmes variables que pipeline/config.py, mais ce conteneur est indépendant
# donc il a besoin de sa propre configuration d'environnement).
ZABBIX_API_URL = os.environ.get("ZABBIX_API_URL", "http://zabbix-web:8080/api_jsonrpc.php")
ZABBIX_API_TOKEN = os.environ.get("ZABBIX_API_TOKEN")
MONITORED_HOST_GROUP = os.environ.get("MONITORED_HOST_GROUP", "Rightsizing")
REFRESH_HOSTS_EVERY_CYCLES = 5  # re-vérifie la liste des hosts toutes les 5 min

KEY_CPU = "sim.cpu.util"
KEY_MEM = "sim.mem.available"
KEY_DISK_PCT = "sim.disk.pused"
KEY_DISK_BYTES = "sim.disk.used"
KEY_LOAD = "sim.load.avg1"

DISK_TOTAL_BYTES = 100 * 1024**3

SLEEP_SECONDS = 60

WITH_ANOMALIES = os.environ.get("WITH_ANOMALIES", "false").lower() == "true"
ANOMALY_EVERY_N_CYCLES = 20
ANOMALY_DURATION_CYCLES = 2
ANOMALY_METRIC_POOL = ["cpu", "mem", "disk", "load"]

LOG_FILE = "/data/injection_log.csv"
STATE_FILE = "/data/injector_state.json"

# ---------------- Paramètres de profils ----------------
PROFILE_PARAMS = {
    "undersized": dict(cpu_mean=88, cpu_std=4, mem_mean=10, mem_std=3,
                        load_mean=6, load_std=1.2, disk_inc=0.10, disk_ceiling=95),
    "oversized": dict(cpu_mean=8, cpu_std=2, mem_mean=82, mem_std=4,
                       load_mean=0.2, load_std=0.1, disk_inc=0.02, disk_ceiling=18),
    "good": dict(cpu_mean=40, cpu_std=6, mem_mean=50, mem_std=6,
                 load_mean=1.5, load_std=0.4, disk_inc=0.03, disk_ceiling=60),
}
PROFILE_NAMES = list(PROFILE_PARAMS.keys())

TRANSITION_DURATION_SECONDS = 2 * 3600
STABLE_DURATION_RANGE_SECONDS = (4 * 3600, 10 * 3600)

# ---------------- Mode "dérive lente" (dédié au forecasting) ----------------
# Contrairement à la rotation ci-dessus (cycles de 6-12h, adaptée à
# classify.py), ce mode simule une dérive CONTINUE sur plusieurs jours,
# sans retour en arrière — nécessaire pour valider forecast.py, dont la
# régression a besoin d'une vraie tendance longue (7-15j) pour être fiable.
# Les hosts listés ici (via la variable d'env SLOW_DRIFT_HOSTS, séparés par
# des virgules) ne participent PAS à la rotation aléatoire des 3 profils de
# base : ils suivent uniquement ce cycle de dérive lente, qui boucle après
# SLOW_DRIFT_CYCLE_DAYS jours pour permettre un test continu sans intervention.
SLOW_DRIFT_HOSTS = set(
    h.strip() for h in os.environ.get("SLOW_DRIFT_HOSTS", "").split(",") if h.strip()
)
SLOW_DRIFT_CYCLE_DAYS = 4
# NOTE : conservé en jours "actifs" conceptuellement, mais voir
# SLOW_DRIFT_CYCLE_HOURS ci-dessous, qui prend le dessus en pratique -----
# FIX USAGE LAPTOP : un cycle exprimé en jours (même actifs) reste trop long
# si l'utilisateur ne dispose que de quelques heures d'utilisation par jour
# -> impossible d'accumuler le budget avant la soutenance. On exprime donc
# le cycle directement en HEURES actives cumulées, atteignable en 1-2
# sessions de travail normales, tout en gardant l'immunité aux coupures
# apportée par active_seconds (aucune session n'est perdue entre les deux).
SLOW_DRIFT_CYCLE_HOURS = 6
SLOW_DRIFT_CYCLE_SECONDS = SLOW_DRIFT_CYCLE_HOURS * 3600

# -----------------------------------------

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

state = {}


def clamp(v, lo=0, hi=100):
    return round(max(lo, min(hi, v)), 2)


def zabbix_api_request(method, params):
    if not ZABBIX_API_TOKEN:
        raise EnvironmentError("ZABBIX_API_TOKEN manquant dans l'environnement de l'injecteur.")

    payload = {"jsonrpc": "2.0", "method": method, "params": params, "id": 1}
    headers = {
        "Content-Type": "application/json-rpc",
        "Authorization": f"Bearer {ZABBIX_API_TOKEN}",
    }
    response = requests.post(ZABBIX_API_URL, json=payload, headers=headers, timeout=10)
    response.raise_for_status()
    result = response.json()
    if "error" in result:
        raise RuntimeError(f"Zabbix API error: {result['error']}")
    return result["result"]


def discover_hosts():
    try:
        groups = zabbix_api_request("hostgroup.get", {
            "filter": {"name": [MONITORED_HOST_GROUP]},
            "output": ["groupid"],
        })
        if not groups:
            logging.warning("Groupe Zabbix '%s' introuvable — aucun host injecté.", MONITORED_HOST_GROUP)
            return []

        hosts = zabbix_api_request("host.get", {
            "groupids": [groups[0]["groupid"]],
            "output": ["host"],
            "filter": {"status": 0},
        })
        return [h["host"] for h in hosts]
    except Exception as e:
        logging.warning("Découverte des hosts échouée (%s) — conservation de la liste actuelle.", e)
        return list(state.keys())


def init_host_state(host, reloaded_entry=None):
    if reloaded_entry is not None:
        state[host] = reloaded_entry
        return

    if host in SLOW_DRIFT_HOSTS:
        state[host] = {
            "mode": "slow_drift",
            # FIX ROBUSTESSE : on ne suit plus le temps "calendaire" écoulé
            # (cycle_start_time / time.time()), mais le temps ACTIF cumulé
            # (active_seconds, incrémenté uniquement quand l'injecteur tourne
            # réellement). Avec l'ancienne approche, une coupure du laptop
            # plus longue que le cycle lui-même déclenchait un reset légitime
            # mais indésirable (observé empiriquement : coupure de 4,55j sur
            # un cycle de 4j). Avec active_seconds, une coupure de n'importe
            # quelle durée ne consomme plus jamais de "budget" du cycle.
            "active_seconds": 0,
            "disk_pused": random.uniform(35, 45),  # départ proche du profil "good"
        }
        logging.info("Nouveau host détecté : %s (mode : dérive lente sur %d heures actives)",
                     host, SLOW_DRIFT_CYCLE_HOURS)
        return

    initial_profile = random.choice(PROFILE_NAMES)

    if initial_profile == "undersized":
        disk_start = random.uniform(75, 80)
    elif initial_profile == "oversized":
        disk_start = random.uniform(10, 15)
    else:
        disk_start = random.uniform(40, 45)

    state[host] = {
        "mode": "rotation",
        "prev_profile": initial_profile,
        "target_profile": initial_profile,
        "phase_start_time": time.time() - TRANSITION_DURATION_SECONDS,
        "stable_duration": random.uniform(*STABLE_DURATION_RANGE_SECONDS),
        "disk_pused": disk_start,
    }
    logging.info("Nouveau host détecté : %s (profil initial : %s)", host, initial_profile)


def sync_hosts(reloaded_state=None):
    discovered = discover_hosts()

    for host in discovered:
        if host not in state:
            reloaded_entry = (reloaded_state or {}).get(host)
            init_host_state(host, reloaded_entry)

    removed = set(state.keys()) - set(discovered)
    if removed:
        logging.info("Host(s) retiré(s) du groupe '%s' (injection stoppée) : %s",
                     MONITORED_HOST_GROUP, removed)

    return discovered


def load_persisted_state():
    if os.path.exists(STATE_FILE):
        try:
            with open(STATE_FILE, "r") as f:
                data = json.load(f)
            logging.info("État précédent rechargé depuis %s (%d host(s))", STATE_FILE, len(data))
            return data
        except (json.JSONDecodeError, OSError) as e:
            logging.warning("Impossible de charger l'état persistant (%s), réinitialisation.", e)
    return {}


def save_persisted_state():
    os.makedirs(os.path.dirname(STATE_FILE), exist_ok=True)
    # FIX CRITIQUE : écriture atomique. L'ancienne version ouvrait STATE_FILE
    # directement en mode "w", ce qui VIDE le fichier avant d'écrire -> une
    # coupure brutale (fermeture du laptop, kill du conteneur) pendant cette
    # fenêtre laisse un JSON tronqué/vide. Au redémarrage suivant, le parsing
    # échoue silencieusement (except JSONDecodeError) et TOUT l'état est
    # perdu, sans trace -> c'est très probablement ce qui a réinitialisé la
    # dérive de docker-host-05 en cours de test. On écrit maintenant dans un
    # fichier temporaire puis on le substitue via os.replace(), une opération
    # atomique : soit l'ancien fichier complet reste, soit le nouveau
    # fichier complet le remplace, jamais un état intermédiaire corrompu.
    tmp_path = STATE_FILE + ".tmp"
    with open(tmp_path, "w") as f:
        json.dump(state, f)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp_path, STATE_FILE)


def interpolate(a, b, progress):
    return a + (b - a) * progress


def grow_disk(host, max_increment, ceiling):
    current = state[host]["disk_pused"]
    increment = random.uniform(0, max_increment)
    new_val = min(current + increment, ceiling)
    state[host]["disk_pused"] = new_val
    return round(new_val, 2)


def advance_host_phase(host):
    s = state[host]
    now = time.time()
    elapsed = now - s["phase_start_time"]

    if elapsed >= TRANSITION_DURATION_SECONDS:
        time_stable = elapsed - TRANSITION_DURATION_SECONDS
        if time_stable >= s["stable_duration"]:
            candidates = [p for p in PROFILE_NAMES if p != s["target_profile"]]
            new_target = random.choice(candidates)
            s["prev_profile"] = s["target_profile"]
            s["target_profile"] = new_target
            s["phase_start_time"] = now
            s["stable_duration"] = random.uniform(*STABLE_DURATION_RANGE_SECONDS)
            logging.info("Host %s : transition %s -> %s", host, s["prev_profile"], new_target)
            elapsed = 0

    progress = min(elapsed / TRANSITION_DURATION_SECONDS, 1.0)
    return s["prev_profile"], s["target_profile"], progress


def generate_rotation_metrics(host):
    prev_profile, target_profile, progress = advance_host_phase(host)
    p_prev = PROFILE_PARAMS[prev_profile]
    p_target = PROFILE_PARAMS[target_profile]

    cpu_mean = interpolate(p_prev["cpu_mean"], p_target["cpu_mean"], progress)
    cpu_std = interpolate(p_prev["cpu_std"], p_target["cpu_std"], progress)
    mem_mean = interpolate(p_prev["mem_mean"], p_target["mem_mean"], progress)
    mem_std = interpolate(p_prev["mem_std"], p_target["mem_std"], progress)
    load_mean = interpolate(p_prev["load_mean"], p_target["load_mean"], progress)
    load_std = interpolate(p_prev["load_std"], p_target["load_std"], progress)
    disk_inc = interpolate(p_prev["disk_inc"], p_target["disk_inc"], progress)
    disk_ceiling = interpolate(p_prev["disk_ceiling"], p_target["disk_ceiling"], progress)

    cpu = clamp(np.random.normal(cpu_mean, cpu_std))
    mem = clamp(np.random.normal(mem_mean, mem_std))
    load = round(max(0, np.random.normal(load_mean, load_std)), 2)
    disk_pct = grow_disk(host, disk_inc, disk_ceiling)
    disk_bytes = int(disk_pct / 100 * DISK_TOTAL_BYTES)

    label = target_profile if progress >= 1.0 else f"{prev_profile}->{target_profile}({int(progress*100)}%)"
    return cpu, mem, disk_pct, disk_bytes, load, label


def generate_slow_drift_metrics(host):
    """Dérive linéaire et continue sur SLOW_DRIFT_CYCLE_DAYS JOURS ACTIFS
    (temps où l'injecteur tourne réellement, pas jours calendaires), d'un
    profil proche de 'good' vers un état critique (comme VM-ERP-01 dans le
    cahier des charges : "CPU trend is increasing..."). Boucle indéfiniment.
    Bruit volontairement modéré (std faible) pour que la tendance reste
    nette -> R² élevé attendu dans forecast.py."""
    s = state[host]
    cycle_seconds = SLOW_DRIFT_CYCLE_SECONDS

    # Chaque appel correspond à un cycle d'injection (~SLEEP_SECONDS) où
    # l'injecteur est effectivement actif -> on incrémente le compteur actif
    # AVANT de calculer progress, pour que ce point reflète bien l'instant présent
    s["active_seconds"] = s.get("active_seconds", 0) + SLEEP_SECONDS

    if s["active_seconds"] >= cycle_seconds:
        s["active_seconds"] = 0
        logging.info("Host %s : cycle de dérive lente (temps actif) terminé, redémarrage.", host)

    progress = s["active_seconds"] / cycle_seconds  # 0.0 -> 1.0 sur le cycle actif

    cpu_mean = 40 + progress * 45     # 40% -> 85%
    mem_mean = 55 - progress * 40     # 55% -> 15%
    load_mean = 1.5 + progress * 3.5  # 1.5 -> 5.0

    cpu = clamp(np.random.normal(cpu_mean, 3))
    mem = clamp(np.random.normal(mem_mean, 3))
    load = round(max(0, np.random.normal(load_mean, 0.3)), 2)
    disk_pct = grow_disk(host, max_increment=0.05 + progress * 0.05, ceiling=90)
    disk_bytes = int(disk_pct / 100 * DISK_TOTAL_BYTES)

    label = f"slow_drift({int(progress*100)}%)"
    return cpu, mem, disk_pct, disk_bytes, load, label


def generate_profile_metrics(host):
    if state[host].get("mode") == "slow_drift":
        return generate_slow_drift_metrics(host)
    return generate_rotation_metrics(host)


def apply_anomaly_override(metric_types, cpu, mem, disk_pct, disk_bytes, load):
    if "cpu" in metric_types:
        cpu = clamp(np.random.normal(96, 2))
    if "mem" in metric_types:
        mem = clamp(np.random.normal(4, 2))
    if "disk" in metric_types:
        disk_pct = clamp(np.random.normal(97, 1))
        disk_bytes = int(disk_pct / 100 * DISK_TOTAL_BYTES)
    if "load" in metric_types:
        load = round(max(0, np.random.normal(12, 1.5)), 2)
    return cpu, mem, disk_pct, disk_bytes, load


def compute_effective_status(cpu, mem, disk_pct, load):
    undersized = (cpu > 80) or (mem < 20) or (disk_pct > 85) or (load > 4)
    oversized = (cpu < 15) and (mem > 70) and (disk_pct < 25) and (load < 0.5)
    if undersized:
        return "undersized"
    elif oversized:
        return "oversized"
    return "good"


def ensure_log_file():
    os.makedirs(os.path.dirname(LOG_FILE), exist_ok=True)
    if not os.path.exists(LOG_FILE):
        with open(LOG_FILE, "w", newline="") as f:
            writer = csv.writer(f)
            writer.writerow([
                "timestamp", "host", "profile_label", "mode", "effective_status",
                "cpu_util", "mem_available", "disk_pused", "disk_used_bytes", "load_avg1"
            ])


def log_injection(host, profile_label, mode, effective_status, cpu, mem, disk_pct, disk_bytes, load):
    with open(LOG_FILE, "a", newline="") as f:
        writer = csv.writer(f)
        writer.writerow([
            int(time.time()), host, profile_label, mode, effective_status,
            cpu, mem, disk_pct, disk_bytes, load
        ])


def send_batch(sender, cycle_count, active_hosts):
    metrics = []
    anomaly_host = None
    anomaly_metrics = []

    if WITH_ANOMALIES and active_hosts and cycle_count % ANOMALY_EVERY_N_CYCLES < ANOMALY_DURATION_CYCLES:
        episode_id = cycle_count // ANOMALY_EVERY_N_CYCLES
        random.seed(episode_id)
        anomaly_host = random.choice(active_hosts)
        n_metrics = random.choice([1, 1, 2])
        anomaly_metrics = random.sample(ANOMALY_METRIC_POOL, k=n_metrics)
        random.seed()

    for host in active_hosts:
        cpu, mem, disk_pct, disk_bytes, load, profile_label = generate_profile_metrics(host)
        mode = "normal"

        if host == anomaly_host:
            cpu, mem, disk_pct, disk_bytes, load = apply_anomaly_override(
                anomaly_metrics, cpu, mem, disk_pct, disk_bytes, load
            )
            mode = "anomaly_" + "_".join(anomaly_metrics)

        effective_status = compute_effective_status(cpu, mem, disk_pct, load)

        metrics.append(ZabbixMetric(host, KEY_CPU, cpu))
        metrics.append(ZabbixMetric(host, KEY_MEM, mem))
        metrics.append(ZabbixMetric(host, KEY_DISK_PCT, disk_pct))
        metrics.append(ZabbixMetric(host, KEY_DISK_BYTES, disk_bytes))
        metrics.append(ZabbixMetric(host, KEY_LOAD, load))

        log_injection(host, profile_label, mode, effective_status, cpu, mem, disk_pct, disk_bytes, load)

    if not metrics:
        logging.info("cycle=%d aucun host actif, rien à envoyer", cycle_count)
        return

    result = sender.send(metrics)
    logging.info(
        f"cycle={cycle_count} hosts={len(active_hosts)} anomaly_host={anomaly_host} "
        f"anomaly_metrics={anomaly_metrics} sent={len(metrics)} result={result}"
    )

    save_persisted_state()


def main():
    ensure_log_file()
    reloaded_state = load_persisted_state()
    active_hosts = sync_hosts(reloaded_state)
    save_persisted_state()

    sender = ZabbixSender(zabbix_server=ZABBIX_SERVER, zabbix_port=ZABBIX_PORT)

    logging.info("Injector started. Groupe surveillé : '%s'. Hosts actifs : %s",
                 MONITORED_HOST_GROUP, active_hosts)
    logging.info("Anomalies enabled: %s", WITH_ANOMALIES)

    cycle_count = 0
    while True:
        if cycle_count % REFRESH_HOSTS_EVERY_CYCLES == 0:
            active_hosts = sync_hosts()

        send_batch(sender, cycle_count, active_hosts)
        cycle_count += 1
        time.sleep(SLEEP_SECONDS)


if __name__ == "__main__":
    main()