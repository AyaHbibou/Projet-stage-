import requests
import time
from datetime import datetime
from psycopg2.extras import execute_values

from config import (
    ZABBIX_API_URL,
    ZABBIX_API_TOKEN,
    MONITORED_HOST_GROUP,
    METRICS,
    METRIC_VALUE_TYPES,
    DEFAULT_LOOKBACK_HOURS,
)
from db import get_connection

HEADERS = {"Content-Type": "application/json-rpc"}


def zabbix_request(method, params):
    payload = {"jsonrpc": "2.0", "method": method, "params": params, "id": 1}
    headers = dict(HEADERS)
    headers["Authorization"] = f"Bearer {ZABBIX_API_TOKEN}"

    response = requests.post(ZABBIX_API_URL, json=payload, headers=headers)
    response.raise_for_status()
    result = response.json()

    if "error" in result:
        raise RuntimeError(f"Zabbix API error: {result['error']}")

    return result["result"]


def get_monitored_hosts():
    groups = zabbix_request("hostgroup.get", {
        "filter": {"name": [MONITORED_HOST_GROUP]},
        "output": ["groupid", "name"],
    })

    if not groups:
        raise RuntimeError(
            f"Groupe Zabbix '{MONITORED_HOST_GROUP}' introuvable. "
            f"Crée ce groupe dans Zabbix et affecte-lui les hosts à analyser."
        )

    group_id = groups[0]["groupid"]

    hosts = zabbix_request("host.get", {
        "groupids": [group_id],
        "output": ["hostid", "host"],
        "filter": {"status": 0},
    })

    host_ids = {h["host"]: h["hostid"] for h in hosts}
    print(f"{len(host_ids)} host(s) découvert(s) dans le groupe '{MONITORED_HOST_GROUP}' : "
          f"{list(host_ids.keys())}")

    if not host_ids:
        print(f"ATTENTION — aucun host actif trouvé dans le groupe '{MONITORED_HOST_GROUP}'.")

    return host_ids


def get_item_ids(host_ids, metric_keys):
    items = zabbix_request("item.get", {
        "hostids": list(host_ids.values()),
        "filter": {"key_": metric_keys},
        "output": ["itemid", "key_", "hostid"],
    })

    hostid_to_name = {v: k for k, v in host_ids.items()}
    mapping = {}
    for item in items:
        host_name = hostid_to_name.get(item["hostid"])
        if host_name:
            mapping[(host_name, item["key_"])] = item["itemid"]

    hosts_with_items = {h for (h, _) in mapping.keys()}
    hosts_without_items = set(host_ids.keys()) - hosts_with_items
    if hosts_without_items:
        print(f"ATTENTION — host(s) sans les items attendus : {hosts_without_items}")

    return mapping


def get_history(item_id, value_type, time_from, time_till):
    history = zabbix_request("history.get", {
        "itemids": item_id,
        "history": value_type,
        "time_from": time_from,
        "time_till": time_till,
        "output": "extend",
        "sortfield": "clock",
        "sortorder": "ASC",
    })
    return history


def get_extraction_state(conn, host, metric_key):
    """Retourne le dernier timestamp déjà extrait pour ce host/métrique,
    ou None si c'est la première extraction (utilise alors DEFAULT_LOOKBACK_HOURS)."""
    cur = conn.cursor()
    cur.execute(
        "SELECT last_extracted_unix FROM extraction_state WHERE host = %s AND metric_key = %s",
        (host, metric_key),
    )
    row = cur.fetchone()
    cur.close()
    return row[0] if row else None


def update_extraction_state(conn, host, metric_key, last_timestamp):
    cur = conn.cursor()
    cur.execute("""
        INSERT INTO extraction_state (host, metric_key, last_extracted_unix)
        VALUES (%s, %s, %s)
        ON CONFLICT (host, metric_key)
        DO UPDATE SET last_extracted_unix = GREATEST(extraction_state.last_extracted_unix, EXCLUDED.last_extracted_unix),
                       updated_at = now()
    """, (host, metric_key, last_timestamp))
    conn.commit()
    cur.close()


def insert_points(conn, rows):
    if not rows:
        return
    cur = conn.cursor()
    execute_values(
        cur,
        """
        INSERT INTO metrics_raw (host, metric_key, metric_name, timestamp_unix, value)
        VALUES %s
        ON CONFLICT (host, metric_key, timestamp_unix) DO NOTHING
        """,
        rows,
        page_size=2000,
    )
    conn.commit()
    cur.close()


def extract_all():
    time_till = int(time.time())
    conn = get_connection()

    host_ids = get_monitored_hosts()
    if not host_ids:
        print("Aucun host à traiter, arrêt.")
        conn.close()
        return

    metric_keys = list(METRICS.keys())
    item_ids = get_item_ids(host_ids, metric_keys)

    total_inserted = 0

    for (host_name, metric_key), item_id in item_ids.items():
        value_type = METRIC_VALUE_TYPES[metric_key]
        friendly_name = METRICS[metric_key]

        last_extracted = get_extraction_state(conn, host_name, metric_key)
        if last_extracted is not None:
            time_from = last_extracted + 1
            mode = "incrémental"
        else:
            time_from = time_till - DEFAULT_LOOKBACK_HOURS * 3600
            mode = f"premier run ({DEFAULT_LOOKBACK_HOURS}h)"

        if time_from >= time_till:
            print(f"{host_name} / {metric_key} → déjà à jour, rien à extraire")
            continue

        history = get_history(item_id, value_type, time_from, time_till)
        print(f"{host_name} / {metric_key} → {len(history)} nouveaux points ({mode})")

        if not history:
            continue

        rows = [
            (host_name, metric_key, friendly_name, int(p["clock"]), float(p["value"]))
            for p in history
        ]

        insert_points(conn, rows)
        total_inserted += len(rows)

        max_ts = max(int(p["clock"]) for p in history)
        update_extraction_state(conn, host_name, metric_key, max_ts)

    conn.close()
    print(f"\n{total_inserted} nouveaux points insérés dans metrics_raw.")
    return total_inserted


if __name__ == "__main__":
    print(f"Extraction incrémentale lancée à {datetime.now()}")
    extract_all()