"""Stage 4. Cleaning and transformation with pandas and NumPy."""
import numpy as np
import pandas as pd

from src import config

FINAL_COLUMNS = [
    "event_id", "event_time", "mag", "mag_type", "mag_bin", "energy_joules",
    "depth_km", "depth_class", "latitude", "longitude", "place", "region",
    "event_type", "status", "alert", "tsunami", "sig", "felt", "net", "nst", "gap", "dmin", "rms",
]


def handle_missing(df):
    """Each column is filled according to what an empty value means in it."""
    missing = df.isna().sum()
    print("Missing values (column: count, %):")
    for column, count in missing[missing > 0].items():
        print(f"  {column}: {count}, {count / len(df) * 100:.1f}%")

    df = df.drop(columns=["tz", "cdi", "mmi"])      # tz empty everywhere; cdi/mmi mostly empty, not needed
    df["felt"] = df["felt"].fillna(0)               # no "Did you feel it?" reports = 0 reports
    df["alert"] = df["alert"].fillna("none")        # no PAGER alert was issued
    for column in ["nst", "gap", "dmin", "rms", "sig"]:
        df[column] = df[column].fillna(df[column].median())
    print("Missing values left:", int(df.isna().sum().sum()))
    return df


def fix_structure(df):
    before = len(df)
    df = df.drop_duplicates(subset=["id"])          # Kafka delivers at least once -> repeats possible
    print("Duplicates removed:", before - len(df))

    df = df.drop(columns=["url", "detail", "ids", "sources", "types", "code", "title", "updated"])
    df = df.rename(columns={"id": "event_id", "time": "event_time", "magType": "mag_type",
                            "type": "event_type", "depth": "depth_km"})

    df["event_time"] = pd.to_datetime(df["event_time"], unit="ms", utc=True)
    for column in ["felt", "sig", "nst", "tsunami"]:
        df[column] = df[column].astype(int)
    return df


def normalize_text(df):
    """'281 km ESE of Attu Station, Alaska' -> 'Alaska'; 'Japan region' -> 'Japan'."""
    regions_before = df["place"].str.split(",").str[-1].str.strip().nunique()
    region = df["place"].str.split(",").str[-1].str.replace(" region", "", regex=False).str.strip()
    df["region"] = (region.str[0].str.upper() + region.str[1:]).replace({"CA": "California", "MX": "Mexico"})

    for column in ["mag_type", "event_type", "status", "alert"]:
        df[column] = df[column].str.strip().str.lower()
    df["net"] = df["net"].str.strip().str.upper()
    print("Regions before normalization:", regions_before, "| after:", df["region"].nunique())
    return df


def add_numpy_columns(df):
    df["energy_joules"] = np.power(10, 1.5 * df["mag"] + 4.8)             # log10(E) = 1.5*M + 4.8
    df["depth_class"] = np.select([df["depth_km"] < 70, df["depth_km"] <= 300],
                                  ["shallow", "intermediate"], default="deep")
    df["mag_bin"] = np.floor(df["mag"]).astype(int)

    strongest = df.loc[df["mag"].idxmax()]
    share = strongest["energy_joules"] / df["energy_joules"].sum() * 100
    print(f"Strongest event: M{strongest['mag']} {strongest['region']}, "
          f"{np.round(share, 1)}% of the total energy of the period")
    return df


def show_transformations(df):
    """Filtering, GroupBy, reshaping on the real data."""
    dangerous = df[(df["mag"] >= 5) & (df["depth_km"] < 70) & (df["event_type"] == "earthquake")]
    print("\nStrong (M>=5) AND shallow (<70 km) earthquakes:", len(dangerous))

    region_summary = (df.groupby("region")
                      .agg(events=("event_id", "count"), avg_mag=("mag", "mean"),
                           max_mag=("mag", "max"), avg_depth_km=("depth_km", "mean"))
                      .round(2).sort_values("events", ascending=False))
    print("\nTop 5 regions (groupby + agg):\n", region_summary.head(), sep="")

    pivot = df.pivot_table(index="depth_class", columns="mag_bin", values="event_id",
                           aggfunc="count", fill_value=0).loc[["shallow", "intermediate", "deep"]]
    print("\nDepth class x magnitude (pivot_table):\n", pivot, sep="")

    daily = df.groupby([df["event_time"].dt.date, "depth_class"])["event_id"].count().unstack(fill_value=0)
    print("\nEvents per day by depth class (unstack), first 3 days:\n", daily.head(3), sep="")


def run(valid_df):
    df = handle_missing(valid_df.copy())
    df = fix_structure(df)
    df = normalize_text(df)
    df = add_numpy_columns(df)
    show_transformations(df)

    clean_df = df[FINAL_COLUMNS].sort_values("event_time").reset_index(drop=True)
    clean_df.to_csv(config.CLEAN_FILE, index=False)
    print("\nRecords after cleaning:", len(clean_df), "| columns:", clean_df.shape[1])
    return clean_df
