from datetime import datetime
import os
import pandas as pd
import requests

OUTPUT_DIR = os.path.join("data", "processed")
OUTPUT_FILE = os.path.join(OUTPUT_DIR, "carbon_intensity_processed.parquet")
API_URL = "https://api.carbonintensity.org.uk/intensity/stats/2026-01-01T00:00Z/2026-01-07T00:00Z"


def fetch_carbon_intensity(api_url: str, output_parquet: str) -> pd.DataFrame:
    """Fetches carbon intensity data from the UK National Grid API,
    normalizes JSON response, and saves to Parquet.
    """
    headers = {"Accept": "application/json"}
    print("Fetching carbon intensity data from API...")

    response = requests.get(api_url, headers=headers)
    if response.status_code != 200:
        raise ConnectionError(f"API request failed with status code: {response.status_code}")

    data = response.json().get("data", [])
    print(f"Retrieved {len(data):,} data points from API.")

    records = []
    for item in data:
        records.append({
            "from_time": pd.to_datetime(item.get("from")),
            "to_time": pd.to_datetime(item.get("to")),
            "intensity_actual": item.get("intensity", {}).get("actual"),
            "intensity_forecast": item.get("intensity", {}).get("forecast"),
            "intensity_index": item.get("intensity", {}).get("index"),
        })

    df = pd.DataFrame(records)

    os.makedirs(os.path.dirname(output_parquet), exist_ok=True)
    df.to_parquet(output_parquet, index=False, engine="pyarrow")
    print(f"Successfully saved {len(df):,} rows to: {output_parquet}")

    return df


if __name__ == "__main__":
    print("--- Starting Stage 3: Carbon Intensity API Ingestion ---")
    start_time = datetime.now()
    fetch_carbon_intensity(API_URL, OUTPUT_FILE)
    elapsed = (datetime.now() - start_time).total_seconds()
    print(f"--- Pipeline Execution Completed in {elapsed:.2f} seconds ---")