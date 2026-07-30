"""
Vérifie la période de rétention (history storage period) configurée sur
chaque item Zabbix des hosts du groupe surveillé, pour confirmer que Zabbix
garde assez d'historique brut pour couvrir DEFAULT_LOOKBACK_HOURS (15 jours).
"""
from config import MONITORED_HOST_GROUP, METRICS
from extract import zabbix_request, get_monitored_hosts


def main():
    host_ids = get_monitored_hosts()
    if not host_ids:
        print("Aucun host trouvé.")
        return

    items = zabbix_request("item.get", {
        "hostids": list(host_ids.values()),
        "filter": {"key_": list(METRICS.keys())},
        "output": ["key_", "history", "name"],
        "selectHosts": ["host"],
    })

    print(f"{'Host':<20} {'Métrique':<20} {'Rétention configurée'}")
    print("-" * 65)
    for item in items:
        host_name = item["hosts"][0]["host"] if item.get("hosts") else "?"
        
        print(f"{host_name:<20} {item['key_']:<20} {item['history']}")


if __name__ == "__main__":
    main()