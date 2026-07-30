import os
from dotenv import load_dotenv

load_dotenv()

# ---------------- API Zabbix ----------------

ZABBIX_API_URL = os.getenv("ZABBIX_API_URL", "http://localhost:8080/api_jsonrpc.php")
ZABBIX_API_TOKEN = os.getenv("ZABBIX_API_TOKEN")

if not ZABBIX_API_TOKEN:
    raise EnvironmentError("ZABBIX_API_TOKEN manquant — vérifie ton fichier .env")

# ---------------- Découverte des hosts ----------------

MONITORED_HOST_GROUP = os.getenv("MONITORED_HOST_GROUP", "Rightsizing")

# ---------------- Métriques ciblées ----------------

METRICS = {
    "sim.cpu.util": "cpu_util",
    "sim.mem.available": "mem_available",
    "sim.disk.pused": "disk_pused",
    "sim.disk.used": "disk_used_bytes",
    "sim.load.avg1": "load_avg1",
}

VALUE_TYPE_FLOAT = 0
VALUE_TYPE_UINT = 3

METRIC_VALUE_TYPES = {
    "sim.cpu.util": VALUE_TYPE_FLOAT,
    "sim.mem.available": VALUE_TYPE_FLOAT,
    "sim.disk.pused": VALUE_TYPE_FLOAT,
    "sim.disk.used": VALUE_TYPE_UINT,
    "sim.load.avg1": VALUE_TYPE_FLOAT,
}

# ---------------- Fenêtre d'extraction ----------------

DEFAULT_LOOKBACK_HOURS = 168    # utilisé seulement si aucun extraction_state
                                 # n'existe encore pour un host/métrique donné

# ---------------- Chemins de sortie (legacy CSV, conservés pour la migration) ----------------

RAW_OUTPUT_DIR = "data/raw"
CLEAN_OUTPUT_DIR = "data/clean"

# ---------------- Base de données PostgreSQL ----------------
# NOTE : le pipeline (extract.py, clean.py, ...) tourne directement sur
# Windows, PAS dans le réseau Docker -> on utilise "localhost" + le port
# EXPOSÉ (5433), pas le nom du service "rightsizing-db" (qui ne serait
# résolvable que depuis l'intérieur du réseau Docker, ex: inject.py).
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = os.getenv("DB_PORT", "5433")
DB_NAME = os.getenv("DB_NAME", "rightsizing")
DB_USER = os.getenv("DB_USER", "rightsizing_user")
DB_PASSWORD = os.getenv("DB_PASSWORD")

if not DB_PASSWORD:
    raise EnvironmentError("DB_PASSWORD manquant — vérifie ton fichier .env")


from urllib.parse import quote_plus
DB_URL = f"postgresql://{quote_plus(DB_USER)}:{quote_plus(DB_PASSWORD)}@{DB_HOST}:{DB_PORT}/{DB_NAME}"