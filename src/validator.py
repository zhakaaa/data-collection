"""Stage 3. Pandera validation of the records received from Kafka."""
import json
from datetime import datetime, timezone

import pandas as pd
import pandera.pandas as pa
from pandera.errors import SchemaErrors

from src import config

YEAR_1900_MS = int(datetime(1900, 1, 1, tzinfo=timezone.utc).timestamp() * 1000)
KNOWN_MAG_TYPES = ["mb", "ml", "md", "mw", "mww", "mwr", "mwc", "mwb", "ms", "mb_lg", "mh", "mi", "ml(texnet)"]


def build_schema():
    """Nine rules: types, required fields, ranges, categories, date/time, unique id."""
    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    return pa.DataFrameSchema(
        {
            "id": pa.Column(str, nullable=False, unique=True),                                  # 1 required + unique
            "mag": pa.Column(float, pa.Check.in_range(0, 10), nullable=False),                  # 2 range
            "depth": pa.Column(float, pa.Check.in_range(-10, 800), nullable=False),             # 3 range
            "latitude": pa.Column(float, pa.Check.in_range(-90, 90), nullable=False),           # 4 range
            "longitude": pa.Column(float, pa.Check.in_range(-180, 180), nullable=False),        # 4 range
            "time": pa.Column(int, pa.Check.in_range(YEAR_1900_MS, now_ms), nullable=False),    # 5 date/time
            "status": pa.Column(str, pa.Check.isin(["reviewed", "automatic"])),                 # 6 category
            "magType": pa.Column(str, pa.Check.isin(KNOWN_MAG_TYPES)),                          # 7 category
            "alert": pa.Column(object, pa.Check.isin(["green", "yellow", "orange", "red"]),     # 8 category
                               nullable=True),
            "tsunami": pa.Column(int, pa.Check.isin([0, 1])),                                    # 9 custom flag
        },
        strict=False,   # other columns are allowed; they are handled in cleaning
    )


def add_test_records(df):
    """Three deliberately invalid records, marked with id TEST_* and is_test=True."""
    df = df.copy()
    df["is_test"] = False
    template = df.iloc[0].to_dict()
    future_ms = int(datetime(2031, 1, 1, tzinfo=timezone.utc).timestamp() * 1000)
    test_records = [
        {**template, "id": "TEST_1", "mag": 12.5, "status": "unknown", "is_test": True},
        {**template, "id": "TEST_2", "latitude": 123.4, "depth": -50.0, "is_test": True},
        {**template, "id": "TEST_3", "mag": None, "time": future_ms, "is_test": True},
    ]
    return pd.concat([df, pd.DataFrame(test_records)], ignore_index=True)


def validate(df):
    """Returns (valid_df, invalid_df). Invalid rows are quarantined to a CSV with their errors."""
    try:
        build_schema().validate(df, lazy=True)              # lazy: collect ALL errors
        failures = pd.DataFrame(columns=["index", "column", "check"])
    except SchemaErrors as errors:
        failures = errors.failure_cases

    failures = failures.dropna(subset=["index"]).astype({"index": int})
    invalid_index = failures["index"].unique()

    invalid_df = df.loc[invalid_index].copy()
    invalid_df["errors"] = (
        failures.assign(error=failures["column"].astype(str) + ": " + failures["check"].astype(str))
        .groupby("index")["error"].apply("; ".join)
    )
    valid_df = df.drop(index=invalid_index)
    invalid_df.to_csv(config.INVALID_FILE, index=False)
    return valid_df, invalid_df


def run():
    with open(config.CONSUMED_FILE) as f:
        df = pd.DataFrame(json.load(f))            # records exactly as received from Kafka
    checked = add_test_records(df)
    valid_df, invalid_df = validate(checked)

    print("Checked records:", len(checked), "(consumed", len(df), "+ 3 test records)")
    print("Valid records:  ", len(valid_df))
    print("Invalid records:", len(invalid_df), "| test records among them:", int(invalid_df["is_test"].sum()))
    for _, row in invalid_df.iterrows():
        print(f"  {row['id']}: {row['errors']}")

    detected = {"TEST_1", "TEST_2", "TEST_3"} <= set(invalid_df["id"])
    print("All test records detected:", detected)

    valid_df = valid_df[~valid_df["is_test"]].drop(columns=["is_test"])     # tests never go further
    return valid_df, {"checked": len(checked), "valid": len(valid_df), "invalid": len(invalid_df),
                      "test_invalid": int(invalid_df["is_test"].sum())}
