"""Stage 2: NESO historic demand ingestion.

Downloads the 2026 demand CSV from NESO, validates it, standardises column names
and saves a Parquet file for the next stages.
"""
from datetime import datetime
from pathlib import Path

import pandas as pd
import requests

# ingestion/batch/<this file> -> project root is two folders up
PROJECT_ROOT = Path(__file__).resolve().parents[2]
RAW_FILE = PROJECT_ROOT / "data" / "raw" / "demanddataupdate_2026.csv"
OUTPUT_FILE = PROJECT_ROOT / "data" / "processed" / "neso_demand_processed.parquet"

DEMAND_URL = (
    "https://api.neso.energy/dataset/8f2fe0af-871c-488d-8bad-960426f24601/"
    "resource/8a4a771c-3929-4e56-93ad-cdf13219dea5/download/demanddataupdate_2026.csv"
)

REQUIRED_COLUMNS = {"settlement_date", "settlement_period", "nd"}


def download_csv(url: str, destination: Path) -> None:
    destination.parent.mkdir(parents=True, exist_ok=True)
    print(f"Downloading NESO demand data from:\n  {url}")
    response = requests.get(url, timeout=60)
    response.raise_for_status()
    destination.write_bytes(response.content)
    print(f"Saved raw file ({len(response.content) / 1024:,.0f} KB) to: {destination}")


def standardise_columns(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    df.columns = [c.strip().lower().replace(" ", "_").replace("-", "_") for c in df.columns]
    return df


def validate(df: pd.DataFrame) -> None:
    missing = REQUIRED_COLUMNS - set(df.columns)
    if missing:
        raise ValueError(f"Missing expected columns: {sorted(missing)}. Got: {list(df.columns)}")

    # 48 periods per day, 46 or 50 on clock-change days
    bad_periods = ~df["settlement_period"].between(1, 50)
    if bad_periods.any():
        raise ValueError(f"{bad_periods.sum()} rows have settlement_period outside 1-50")

    dupes = df.duplicated(subset=["settlement_date", "settlement_period"]).sum()
    if dupes:
        print(f"WARNING: {dupes} duplicate (date, period) rows found; keeping the last of each")


def ingest_neso_demand(url: str, raw_file: Path, output_parquet: Path) -> pd.DataFrame:
    download_csv(url, raw_file)

    df = standardise_columns(pd.read_csv(raw_file))
    print(f"Raw rows: {len(df):,} | columns: {len(df.columns)}")

    df["settlement_date"] = pd.to_datetime(df["settlement_date"], errors="raise")
    df["settlement_period"] = df["settlement_period"].astype("int64")

    validate(df)

    df = (
        df.drop_duplicates(subset=["settlement_date", "settlement_period"], keep="last")
        .sort_values(["settlement_date", "settlement_period"])
        .reset_index(drop=True)
    )

    output_parquet.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(output_parquet, index=False, engine="pyarrow")

    print(f"Date range: {df['settlement_date'].min().date()} -> {df['settlement_date'].max().date()}")
    print(f"Saved {len(df):,} rows to: {output_parquet}")
    return df


if __name__ == "__main__":
    print("--- Starting Stage 2: NESO Demand Ingestion ---")
    started = datetime.now()
    ingest_neso_demand(DEMAND_URL, RAW_FILE, OUTPUT_FILE)
    print(f"--- Completed in {(datetime.now() - started).total_seconds():.2f} seconds ---")