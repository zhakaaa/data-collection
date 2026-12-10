# SIS 2: Data Streaming and Validation Pipeline with Apache Kafka and Pandera

Course: Data Collection & Preparation

## Project overview

The pipeline collects real earthquake data from a public API, streams it through a real Apache Kafka
broker, validates it with Pandera, cleans and transforms it with pandas and NumPy, stores it in SQLite3
and runs exploratory data analysis.

```
USGS API ──► data/raw ──► Kafka Producer ──► topic "earthquakes" ──► Kafka Consumer
        ──► Pandera validation ──► cleaning + transformation ──► SQLite3 (data/output.db)
        ──► EDA + figures ──► pipeline verification
```

**Data source:** USGS Earthquake Catalog API (public, no key) — https://earthquake.usgs.gov/fdsnws/event/1/

| Parameter | Value | Meaning |
|---|---|---|
| endpoint | `https://earthquake.usgs.gov/fdsnws/event/1/query` | event search |
| `format` | `geojson` | JSON answer |
| `starttime` / `endtime` | `2026-11-01` / `2026-12-01` | November 2026 |
| `minmagnitude` | `4` | only M4.0+ events |
| `orderby` | `time-asc` | oldest first |

Result: 1064 events with numerical (magnitude, depth, coordinates), categorical (magnitude type, status,
network, alert) and date/time (event time) fields.

## Project structure

```
sis2-kafka-pandera/
├── README.md
├── requirements.txt
├── .env.example            example settings (no secrets are needed)
├── main.py                 runs all stages in order
├── src/
│   ├── config.py           settings and file paths
│   ├── api_client.py       stage 1: API collection, error handling, raw data
│   ├── kafka_utils.py      broker availability check
│   ├── producer.py         stage 2a: Kafka producer (separate script)
│   ├── consumer.py         stage 2b: Kafka consumer (separate script)
│   ├── validator.py        stage 3: Pandera schema, test records, quarantine
│   ├── cleaner.py          stage 4: cleaning and transformation
│   ├── loader.py           stage 5: SQLite3 schema, idempotent loading, SQL checks
│   └── analysis.py         stage 6: EDA, figures, data dictionary
├── data/                   created by the pipeline
│   ├── raw/api_response.json   original API answer
│   ├── raw/raw_records.json    flat records (producer input)
│   ├── raw_data.csv            flat records as CSV
│   ├── consumed_records.json   records received from Kafka
│   ├── invalid_records.csv     quarantined invalid records with their errors
│   ├── clean_data.csv          cleaned dataset
│   └── output.db               SQLite3 database
├── figures/                4 PNG figures
├── docs/data_dictionary.md
└── report/                 project report (PDF)
```

## Requirements

- Python 3.12 (tested with 3.12.15)
- Docker (on macOS: Docker Desktop or Colima)
- Internet access for the API

## 1. Install dependencies

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

`kafka-python` is pinned to 2.3.3: version 3.0 renamed its error classes.

## 2. Start the Kafka broker

One broker in Docker, KRaft mode (no ZooKeeper needed):

```bash
docker run -d --name sis2-kafka -p 9092:9092 apache/kafka:3.9.0
```

On macOS with Colima, start Colima first: `colima start`.

Next time the container already exists, so only start it:

```bash
docker start sis2-kafka
```

Check that the broker answers:

```bash
docker exec sis2-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
```

## 3. Kafka topic configuration

The producer creates the topic automatically: name `earthquakes`, 1 partition (keeps the order of
messages), replication factor 1 (one broker). Before each run the topic is deleted and created again,
so one run is one finite stream and the consumer reads only the messages of this run.

## 4. API and connection settings

No API key is required. The defaults are in `src/config.py`. To use another broker address or topic:

```bash
export KAFKA_SERVER=127.0.0.1:9092
export KAFKA_TOPIC=earthquakes
```

The default address is `127.0.0.1:9092`, not `localhost:9092`: on macOS `localhost` may resolve to IPv6
(`::1`), while Docker publishes the port on IPv4 only.

## 5. Run the pipeline

**Whole pipeline, from an empty database:**

```bash
python main.py --fresh-db
```

**Each stage separately** (same order as in `main.py`):

```bash
python -m src.api_client     # 1. collect from the API -> data/raw
python -m src.producer       # 2a. send records to the topic
python -m src.consumer       # 2b. read records from the topic
```

The producer and the consumer are separate scripts and can run in two terminals. The consumer stops
when it has read as many messages as the producer published, or after 10 seconds without messages.

**Idempotency across runs:** run the pipeline again without `--fresh-db`:

```bash
python main.py
```

The existing database is kept; both loads insert 0 rows and the table still has 1064 rows.

## 6. Database verification

`main.py` runs the SQL checks itself (row count, duplicate ids, test records, value ranges).
You can also query the database directly:

```bash
sqlite3 data/output.db "SELECT COUNT(*) FROM earthquakes;"
sqlite3 data/output.db "SELECT event_id, COUNT(*) FROM earthquakes GROUP BY event_id HAVING COUNT(*) > 1;"
sqlite3 data/output.db "SELECT region, COUNT(*) AS n FROM earthquakes GROUP BY region ORDER BY n DESC LIMIT 5;"
```

## 7. Analysis results and figures

Stage 6 reads the data back from `data/output.db` and writes:

- `figures/fig1_magnitude_distribution.png`
- `figures/fig2_epicenters_map.png`
- `figures/fig3_top_regions.png`
- `figures/fig4_daily_activity.png`
- `docs/data_dictionary.md`

## Expected output

At the end `main.py` prints the verification table:

| Stage | Records |
|---|---|
| collected from API | 1064 |
| published to Kafka | 1064 |
| consumed from Kafka | 1064 |
| checked by Pandera (+3 test records) | 1067 |
| valid | 1064 |
| invalid (the 3 test records) | 3 |
| after cleaning | 1064 |
| inserted by load 1 (with `--fresh-db`) | 1064 |
| inserted by load 2 | 0 |
| stored in SQLite3 | 1064 |

## How to check that the run was successful

1. `published` = `consumed` and `bad messages: 0`.
2. `All test records detected: True`, and the invalid records are exactly `TEST_1`, `TEST_2`, `TEST_3`.
3. `Load 2 -> inserted 0` and `Stored data unchanged after the second load: True`.
4. SQL checks: `duplicate ids 0`, `test records 0`.
5. `database ids equal cleaned ids: True`.
6. Four PNG files in `figures/`.

If the broker is not running, the scripts stop with:
`ERROR: Kafka broker is not available at 127.0.0.1:9092. Start it first: docker start sis2-kafka (see README)`.

## Stop Kafka

```bash
docker stop sis2-kafka
```
