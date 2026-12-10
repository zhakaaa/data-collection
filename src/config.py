"""Settings shared by all modules. Paths are relative to the project folder."""
import os
from pathlib import Path

PROJECT_DIR = Path(__file__).resolve().parents[1]
DATA_DIR = PROJECT_DIR / "data"
FIGURES_DIR = PROJECT_DIR / "figures"
DOCS_DIR = PROJECT_DIR / "docs"

# Kafka. 127.0.0.1 instead of "localhost": on macOS "localhost" may resolve to IPv6 (::1),
# while Docker publishes the port only on IPv4. Can be changed with the KAFKA_SERVER variable.
KAFKA_SERVER = os.environ.get("KAFKA_SERVER", "127.0.0.1:9092")
TOPIC = os.environ.get("KAFKA_TOPIC", "earthquakes")
CONSUMER_GROUP = "sis2-consumer"
CONSUMER_TIMEOUT_MS = 10_000

# USGS Earthquake Catalog API (public, no key)
API_URL = "https://earthquake.usgs.gov/fdsnws/event/1/query"
API_PARAMS = {
    "format": "geojson",
    "starttime": "2026-11-01",
    "endtime": "2026-12-01",
    "minmagnitude": 4,
    "orderby": "time-asc",
}

# Files that connect the stages
API_RESPONSE_FILE = DATA_DIR / "raw" / "api_response.json"
RAW_RECORDS_FILE = DATA_DIR / "raw" / "raw_records.json"
RAW_CSV_FILE = DATA_DIR / "raw_data.csv"
PRODUCER_STATS_FILE = DATA_DIR / "producer_stats.json"
CONSUMED_FILE = DATA_DIR / "consumed_records.json"
CONSUMER_STATS_FILE = DATA_DIR / "consumer_stats.json"
INVALID_FILE = DATA_DIR / "invalid_records.csv"
CLEAN_FILE = DATA_DIR / "clean_data.csv"
DB_FILE = DATA_DIR / "output.db"
