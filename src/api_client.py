"""Stage 1. Collect earthquakes from the USGS API and save the original data."""
import json
import sys

import pandas as pd
import requests

from src import config


def fetch_earthquakes(url=config.API_URL, params=config.API_PARAMS):
    """Send the request. Returns the JSON answer or None if anything went wrong."""
    try:
        response = requests.get(url, params=params, timeout=60)
        response.raise_for_status()          # 4xx / 5xx -> exception
        data = response.json()               # not JSON -> ValueError
    except requests.exceptions.RequestException as error:
        print("Request failed:", error)
        return None
    except ValueError:
        print("The answer is not valid JSON")
        return None

    if "features" not in data:
        print("Unexpected answer format: no 'features'")
        return None
    print("Status:", response.status_code, "| URL:", response.url)
    return data


def flatten_feature(feature):
    """GeoJSON feature -> one flat record (dict)."""
    record = dict(feature["properties"])
    longitude, latitude, depth = feature["geometry"]["coordinates"]
    record["id"] = feature["id"]
    record["longitude"] = longitude
    record["latitude"] = latitude
    record["depth"] = depth
    return record


def collect():
    """Download, flatten and save the raw data. Returns the list of records."""
    answer = fetch_earthquakes()
    if answer is None:
        raise RuntimeError("API data collection failed")

    records = [flatten_feature(feature) for feature in answer["features"]]

    config.RAW_RECORDS_FILE.parent.mkdir(parents=True, exist_ok=True)
    with open(config.API_RESPONSE_FILE, "w") as f:
        json.dump(answer, f)                 # original answer, unchanged
    with open(config.RAW_RECORDS_FILE, "w") as f:
        json.dump(records, f)                # input for the producer
    pd.DataFrame(records).to_csv(config.RAW_CSV_FILE, index=False)

    print("Collected records:", len(records))
    return records


if __name__ == "__main__":
    try:
        collect()
    except RuntimeError as error:
        print("ERROR:", error)
        sys.exit(1)
