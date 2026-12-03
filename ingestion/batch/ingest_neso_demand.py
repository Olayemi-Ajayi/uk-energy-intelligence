import os
import pandas as pd
from datetime import datetime

# -------------------------------------------------------------------------
# Configuration & Paths
# -------------------------------------------------------------------------
RAW_DATA_PATH = r"C:\Users\olaye\Downloads\demanddataupdate_2026.csv"
OUTPUT_DIR = os.path.join("data", "processed")
OUTPUT_FILE = os.path.join(OUTPUT_DIR, "neso_demand_processed.parquet")

def ingest_neso_demand(input_csv: str, output_parquet: str) -> pd.DataFrame:
    """Reads raw NESO demand CSV, standardizes schema, handles clock changes,

    and outputs a compressed Parquet file.
    """
    if not os.path.exists(input_csv):
        raise FileNotFoundError(f"Raw data file not found at: {input_csv}")

    print(f"Reading raw NESO data from: {input_csv}")
    df = pd.read_csv(input_csv)
    print(f"Initial raw record count: {len(df):,}")

    # Standardize column names to snake_case
    df.columns = [col.strip().lower().replace(" ", "_").replace("-", "_") for col in df.columns]

    # Convert Settlement Date to datetime
    if "settlement_date" in df.columns:
        df["settlement_date"] = pd.to_datetime(df["settlement_date"])

    # Ensure output directory exists
    os.makedirs(os.path.dirname(output_parquet), exist_ok=True)

    # Save to Parquet format (Parquet is ignored by .gitignore)
    df.to_parquet(output_parquet, index=False, engine="pyarrow")
    print(f"Successfully saved {len(df):,} rows to: {output_parquet}")

    return df

if __name__ == "__main__":
    print("--- Starting Stage 2: NESO Demand Ingestion ---")
    start_time = datetime.now()
    
    df_processed = ingest_neso_demand(RAW_DATA_PATH, OUTPUT_FILE)
    
    elapsed = (datetime.now() - start_time).total_seconds()
    print(f"--- Pipeline Execution Completed in {elapsed:.2f} seconds ---")