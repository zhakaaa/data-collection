"""Stage 6. EDA and figures. The data is read back from the SQLite database."""
import sqlite3

import matplotlib
matplotlib.use("Agg")                     # save figures to files, no window needed
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

from src import config

DEPTH_ORDER = ["shallow", "intermediate", "deep"]
DEPTH_COLORS = {"shallow": "tab:orange", "intermediate": "tab:green", "deep": "tab:blue"}


def load_from_db():
    with sqlite3.connect(config.DB_FILE) as conn:
        df = pd.read_sql_query("SELECT * FROM earthquakes", conn)
    df["event_time"] = pd.to_datetime(df["event_time"])     # SQLite stores dates as text
    return df


def describe(df):
    print("Shape:", df.shape)
    print("\nData types:\n", df.dtypes.to_string(), sep="")
    print("\nDescriptive statistics:\n", df[["mag", "depth_km", "sig", "felt", "gap", "rms"]].describe().round(2), sep="")

    mags = df["mag"].to_numpy()
    print(f"\nMagnitude: mean {mags.mean():.2f} | median {np.median(mags)} | std {mags.std():.2f}")
    print("Events with M >= 6:", int((mags >= 6).sum()), "| with tsunami flag:", int(df["tsunami"].sum()))
    for column in ["depth_class", "mag_type", "alert"]:
        print(f"\n{column} (%):\n", df[column].value_counts(normalize=True).mul(100).round(1).to_string(), sep="")

    print("\nBy depth class:\n", df.groupby("depth_class")
          .agg(events=("event_id", "count"), avg_mag=("mag", "mean"), max_mag=("mag", "max"),
               avg_depth=("depth_km", "mean")).round(2).loc[DEPTH_ORDER], sep="")


def plot_magnitudes(df):
    fig, ax = plt.subplots(figsize=(8, 4.5))
    ax.hist(df["mag"], bins=np.arange(4.0, df["mag"].max() + 0.2, 0.1), color="steelblue", edgecolor="white")
    ax.set_yscale("log")
    ax.set_title("Earthquakes M4+ in November 2026: distribution of magnitudes")
    ax.set_xlabel("Magnitude")
    ax.set_ylabel("Number of events (log scale)")
    fig.tight_layout()
    fig.savefig(config.FIGURES_DIR / "fig1_magnitude_distribution.png", dpi=120)
    plt.close(fig)
    counts = {m: int((df["mag"] >= m).sum()) for m in [4, 5, 6, 7]}
    print("Fig 1. Events with M >= 4/5/6/7:", counts, "- each step is about 7-10 times rarer (Gutenberg-Richter)")


def plot_map(df):
    fig, ax = plt.subplots(figsize=(11, 5.5))
    for depth_class in DEPTH_ORDER:
        part = df[df["depth_class"] == depth_class]
        ax.scatter(part["longitude"], part["latitude"], s=(part["mag"] - 3.5) ** 3 * 8, alpha=0.6,
                   color=DEPTH_COLORS[depth_class], label=f"{depth_class} ({len(part)})")
    ax.set_xlim(-180, 180)
    ax.set_ylim(-90, 90)
    ax.set_title("Epicenters of M4+ earthquakes, November 2026 (point size = magnitude)")
    ax.set_xlabel("Longitude")
    ax.set_ylabel("Latitude")
    ax.legend(title="Depth class")
    ax.grid(alpha=0.3)
    fig.tight_layout()
    fig.savefig(config.FIGURES_DIR / "fig2_epicenters_map.png", dpi=120)
    plt.close(fig)
    print("Fig 2. Epicenters follow plate boundaries; deep events only in subduction zones")


def plot_regions(df):
    top = df["region"].value_counts().head(10).sort_values()
    fig, ax = plt.subplots(figsize=(8, 5))
    top.plot(kind="barh", ax=ax, color="indianred")
    ax.set_title("Top 10 regions by number of M4+ earthquakes, November 2026")
    ax.set_xlabel("Number of events")
    ax.set_ylabel("Region")
    fig.tight_layout()
    fig.savefig(config.FIGURES_DIR / "fig3_top_regions.png", dpi=120)
    plt.close(fig)
    print(f"Fig 3. Most active: {top.index[-1]} ({top.iloc[-1]}), {top.index[-2]} ({top.iloc[-2]}); "
          f"top 10 regions hold {top.sum() / len(df) * 100:.1f}% of events")


def plot_daily(df):
    daily = (df.groupby([df["event_time"].dt.date, "depth_class"])["event_id"].count()
             .unstack(fill_value=0)[DEPTH_ORDER])
    fig, ax = plt.subplots(figsize=(11, 4.5))
    daily.plot(kind="bar", stacked=True, ax=ax, color=[DEPTH_COLORS[d] for d in DEPTH_ORDER], width=0.85)
    ax.set_title("M4+ earthquakes per day by depth class, November 2026")
    ax.set_xlabel("Date")
    ax.set_ylabel("Number of events")
    ax.set_xticklabels([d.strftime("%d") for d in daily.index], rotation=0)
    ax.legend(title="Depth class")
    fig.tight_layout()
    fig.savefig(config.FIGURES_DIR / "fig4_daily_activity.png", dpi=120)
    plt.close(fig)

    per_day = daily.sum(axis=1)
    busiest = per_day.idxmax()
    top_region = df[df["event_time"].dt.date == busiest]["region"].value_counts()
    print(f"Fig 4. Mean {per_day.mean():.1f} events/day; busiest {busiest}: {per_day.max()} events, "
          f"{top_region.iloc[0]} of them in {top_region.index[0]} (aftershock sequence)")


def write_data_dictionary(df):
    meaning = {
        "event_id": "Unique USGS event id (primary key)",
        "event_time": "Time of the earthquake, UTC (ISO 8601 text in SQLite)",
        "mag": "Magnitude",
        "mag_type": "Method used to calculate the magnitude (mb, mww, ml, ...)",
        "mag_bin": "Whole part of the magnitude (NumPy floor)",
        "energy_joules": "Released energy, 10^(1.5*mag + 4.8) J (NumPy)",
        "depth_km": "Depth of the hypocenter, km",
        "depth_class": "shallow < 70 km, intermediate 70-300 km, deep > 300 km",
        "latitude": "Latitude of the epicenter",
        "longitude": "Longitude of the epicenter",
        "place": "Text description of the location from USGS",
        "region": "Normalized region / country taken from place",
        "event_type": "Type of seismic event",
        "status": "reviewed by a seismologist or automatic",
        "alert": "PAGER alert level; none = no alert issued",
        "tsunami": "1 if a tsunami bulletin was issued",
        "sig": "USGS significance score",
        "felt": "Number of 'Did you feel it?' reports (0 if none)",
        "net": "Seismic network that provided the data",
        "nst": "Number of seismic stations used",
        "gap": "Largest azimuthal gap between stations, degrees",
        "dmin": "Distance to the nearest station, degrees",
        "rms": "Travel time residual, seconds",
    }
    table = pd.DataFrame({
        "column": df.columns,
        "type": [str(t) for t in df.dtypes],
        "meaning": [meaning[c] for c in df.columns],
        "example": [str(df[c].iloc[0]) for c in df.columns],
        "missing allowed": ["Yes" if c == "place" else "No" for c in df.columns],
    })
    config.DOCS_DIR.mkdir(exist_ok=True)
    with open(config.DOCS_DIR / "data_dictionary.md", "w") as f:
        f.write("# Data dictionary: table `earthquakes` (data/output.db)\n\n")
        f.write(table.to_markdown(index=False) + "\n")
    print("Data dictionary written to docs/data_dictionary.md")


def run():
    config.FIGURES_DIR.mkdir(exist_ok=True)
    df = load_from_db()
    describe(df)
    print()
    plot_magnitudes(df)
    plot_map(df)
    plot_regions(df)
    plot_daily(df)
    write_data_dictionary(df)
