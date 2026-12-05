"""Stage 3: UK Carbon Intensity API ingestion (half-hourly).

Reads the date range from the NESO demand Parquet so both datasets cover the
same period, then fetches carbon intensity in 13-day chunks (the API allows at
most 14 days per request).
"""
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import requests

# ingestion/api/<this file> -> project root is two folders up
PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEMAND_PARQUET = PROJECT_ROOT / "data" / "processed" / "neso_demand_processed.parquet"
OUTPUT_FILE = PROJECT_ROOT / "data" / "processed" / "carbon_intensity_processed.parquet"

API_BASE = "https://api.carbonintensity.org.uk/intensity"
CHUNK_DAYS = 13


def fmt(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%MZ")


def get_date_window() -> tuple[datetime, datetime]:
    if not DEMAND_PARQUET.exists():
        raise FileNotFoundError(f"Run Stage 2 first. Missing: {DEMAND_PARQUET}")
    dates = pd.read_parquet(DEMAND_PARQUET, columns=["settlement_date"])["settlement_date"]
    start = dates.min().to_pydatetime().replace(tzinfo=timezone.utc)
    end = dates.max().to_pydatetime().replace(tzinfo=timezone.utc) + timedelta(days=1)
    return start, end


def fetch_chunk(start: datetime, end: datetime, retries: int = 3) -> list[dict]:
    url = f"{API_BASE}/{fmt(start)}/{fmt(end)}"
    for attempt in range(1, retries + 1):
        try:
            response = requests.get(url, headers={"Accept": "application/json"}, timeout=30)
            if response.status_code == 200:
                return response.json().get("data", [])
            print(f"  attempt {attempt}: status {response.status_code} for {url}")
        except requests.RequestException as exc:
            print(f"  attempt {attempt}: {exc}")
        time.sleep(2 * attempt)
    raise ConnectionError(f"API request failed after {retries} attempts: {url}")


def fetch_carbon_intensity(start: datetime, end: datetime) -> pd.DataFrame:
    print(f"Fetching carbon intensity {fmt(start)} -> {fmt(end)}")
    records = []
    cursor = start
    while cursor < end:
        chunk_end = min(cursor + timedelta(days=CHUNK_DAYS), end)
        data = fetch_chunk(cursor, chunk_end)
        print(f"  {fmt(cursor)} -> {fmt(chunk_end)}: {len(data):,} points")
        for item in data:
            intensity = item.get("intensity") or {}
            records.append({
                "from_time": item.get("from"),
                "to_time": item.get("to"),
                "intensity_actual": intensity.get("actual"),
                "intensity_forecast": intensity.get("forecast"),
                "intensity_index": intensity.get("index"),
            })
        cursor = chunk_end

    df = pd.DataFrame(records)
    df["from_time"] = pd.to_datetime(df["from_time"], utc=True)
    df["to_time"] = pd.to_datetime(df["to_time"], utc=True)
    for col in ("intensity_actual", "intensity_forecast"):
        df[col] = pd.to_numeric(df[col], errors="coerce").astype("float64")

    return (
        df.drop_duplicates(subset="from_time")
        .sort_values("from_time")
        .reset_index(drop=True)
    )


if __name__ == "__main__":
    print("--- Starting Stage 3: Carbon Intensity API Ingestion ---")
    started = datetime.now()
    window_start, window_end = get_date_window()
    df = fetch_carbon_intensity(window_start, window_end)

    OUTPUT_FILE.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(OUTPUT_FILE, index=False, engine="pyarrow")

    print(f"Rows: {len(df):,} | {df['from_time'].min()} -> {df['from_time'].max()}")
    print(f"Null intensity_actual: {df['intensity_actual'].isna().sum():,}")
    print(f"Saved to: {OUTPUT_FILE}")
    print(f"--- Completed in {(datetime.now() - started).total_seconds():.2f} seconds ---")