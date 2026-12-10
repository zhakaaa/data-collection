"""Stage 5. SQLite3 storage with a primary key and idempotent loading."""
import sqlite3

import pandas as pd

from src import config

CREATE_TABLE = """
CREATE TABLE IF NOT EXISTS earthquakes (
    event_id      TEXT PRIMARY KEY NOT NULL,   -- SQLite allows NULL in a TEXT key without NOT NULL
    event_time    TEXT NOT NULL,               -- ISO 8601, UTC
    mag           REAL NOT NULL CHECK (mag BETWEEN 0 AND 10),
    mag_type      TEXT NOT NULL,
    mag_bin       INTEGER NOT NULL,
    energy_joules REAL NOT NULL,
    depth_km      REAL NOT NULL,
    depth_class   TEXT NOT NULL CHECK (depth_class IN ('shallow', 'intermediate', 'deep')),
    latitude      REAL NOT NULL CHECK (latitude BETWEEN -90 AND 90),
    longitude     REAL NOT NULL CHECK (longitude BETWEEN -180 AND 180),
    place         TEXT,
    region        TEXT NOT NULL,
    event_type    TEXT NOT NULL,
    status        TEXT NOT NULL,
    alert         TEXT NOT NULL,
    tsunami       INTEGER NOT NULL CHECK (tsunami IN (0, 1)),
    sig           INTEGER,
    felt          INTEGER,
    net           TEXT,
    nst           INTEGER,
    gap           REAL,
    dmin          REAL,
    rms           REAL
)
"""

VERIFY_QUERIES = {
    "rows in table": "SELECT COUNT(*) FROM earthquakes",
    "duplicate ids": "SELECT COUNT(*) FROM (SELECT event_id FROM earthquakes GROUP BY event_id HAVING COUNT(*) > 1)",
    "test records": "SELECT COUNT(*) FROM earthquakes WHERE event_id LIKE 'TEST_%'",
    "mag out of range": "SELECT COUNT(*) FROM earthquakes WHERE mag < 0 OR mag > 10",
}


def connect():
    conn = sqlite3.connect(config.DB_FILE)
    conn.execute(CREATE_TABLE)
    conn.commit()
    return conn


def load_records(conn, data):
    """INSERT OR IGNORE: a row whose event_id is already stored is skipped. Returns rows inserted."""
    rows = data.copy()
    rows["event_time"] = rows["event_time"].dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    rows = rows.astype(object).where(rows.notna(), None)            # NaN -> NULL
    columns = list(rows.columns)
    sql = (f"INSERT OR IGNORE INTO earthquakes ({', '.join(columns)}) "
           f"VALUES ({', '.join(':' + c for c in columns)})")

    changes_before = conn.total_changes
    conn.executemany(sql, rows.to_dict(orient="records"))
    conn.commit()
    return conn.total_changes - changes_before


def snapshot(conn):
    return pd.read_sql_query("SELECT * FROM earthquakes ORDER BY event_id", conn)


def run(clean_df):
    conn = connect()
    print(pd.read_sql_query("PRAGMA table_info(earthquakes)", conn)[["name", "type", "notnull", "pk"]]
          .to_string(index=False))

    inserted_first = load_records(conn, clean_df)
    first = snapshot(conn)
    print(f"\nLoad 1 -> inserted {inserted_first}, rows in table {len(first)}")

    inserted_second = load_records(conn, clean_df)                     # idempotency test
    second = snapshot(conn)
    print(f"Load 2 -> inserted {inserted_second}, rows in table {len(second)}")
    print("Stored data unchanged after the second load:", first.equals(second))

    print("\nSQL verification:")
    for name, sql in VERIFY_QUERIES.items():
        print(f"  {name:17} {conn.execute(sql).fetchone()[0]}")
    print(pd.read_sql_query(
        "SELECT MIN(event_time) AS first_event, MAX(event_time) AS last_event, "
        "MIN(mag) AS min_mag, MAX(mag) AS max_mag FROM earthquakes", conn).to_string(index=False))

    stored = conn.execute("SELECT COUNT(*) FROM earthquakes").fetchone()[0]
    same_ids = set(second["event_id"]) == set(clean_df["event_id"])
    conn.close()
    print(f"\nProcessed records: {len(clean_df)} | stored records: {stored} | same ids: {same_ids}")
    return {"inserted_first": inserted_first, "inserted_second": inserted_second, "stored": stored,
            "unchanged": first.equals(second), "same_ids": same_ids}
