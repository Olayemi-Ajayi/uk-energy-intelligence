"""Stage 4: PySpark data validation.

Location: validation/validate_datasets.py

Checks both Parquet datasets for nulls, duplicates, missing half-hours and
sensible value ranges, then checks that every demand row has a carbon match.
"""
import os
import sys
from datetime import datetime
from pathlib import Path

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEMAND_PARQUET = PROJECT_ROOT / "data" / "processed" / "neso_demand_processed.parquet"
CARBON_PARQUET = PROJECT_ROOT / "data" / "processed" / "carbon_intensity_processed.parquet"

HALF_HOUR_SECONDS = 1800
results: list[bool] = []


def check(name: str, passed: bool, detail: str = "") -> None:
    results.append(passed)
    status = "PASS" if passed else "FAIL"
    print(f"[{status}] {name}" + (f" - {detail}" if detail else ""))


def get_spark_session(app_name: str = "UKEnergyValidation") -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def read_parquet(spark: SparkSession, path: Path) -> DataFrame:
    if not path.exists():
        raise FileNotFoundError(f"Missing input: {path}")
    return spark.read.parquet(path.as_uri())


def add_demand_timestamp(df: DataFrame) -> DataFrame:
    """UTC start of each settlement period.

    A settlement day starts at local (Europe/London) midnight. Treat that as a UTC
    instant, then add (period - 1) * 30 minutes. This stays correct on the 46- and
    50-period clock-change days.
    """
    local_midnight_utc = F.to_utc_timestamp(
        F.col("settlement_date").cast("date").cast("timestamp"), "Europe/London"
    )
    return df.withColumn(
        "period_start_utc",
        (local_midnight_utc.cast("long") + (F.col("settlement_period") - 1) * HALF_HOUR_SECONDS).cast("timestamp"),
    )


def null_counts(df: DataFrame, columns: list[str]) -> dict:
    return df.agg(*[F.count(F.when(F.col(c).isNull(), 1)).alias(c) for c in columns]).first().asDict()


def check_continuity(df: DataFrame, ts_col: str, label: str) -> None:
    lo, hi, distinct = df.agg(
        F.min(F.col(ts_col).cast("long")),
        F.max(F.col(ts_col).cast("long")),
        F.countDistinct(ts_col),
    ).first()
    expected = (hi - lo) // HALF_HOUR_SECONDS + 1
    check(f"{label}: no missing half-hours", distinct == expected, f"{distinct:,} present vs {expected:,} expected")


def validate(spark: SparkSession) -> None:
    print("\n--- 1. Load ---")
    demand = add_demand_timestamp(read_parquet(spark, DEMAND_PARQUET))
    carbon = read_parquet(spark, CARBON_PARQUET).withColumn("period_start_utc", F.col("from_time").cast("timestamp"))

    print("Demand schema:")
    demand.printSchema()
    print("Carbon schema:")
    carbon.printSchema()

    demand_rows, carbon_rows = demand.count(), carbon.count()
    check("Demand has rows", demand_rows > 0, f"{demand_rows:,}")
    check("Carbon has rows", carbon_rows > 0, f"{carbon_rows:,}")

    print("\n--- 2. Nulls ---")
    d_nulls = null_counts(demand, ["settlement_date", "settlement_period", "nd", "period_start_utc"])
    c_nulls = null_counts(carbon, ["from_time", "to_time", "intensity_actual", "intensity_forecast", "intensity_index"])
    check("Demand key columns have no nulls", sum(d_nulls.values()) == 0, str(d_nulls))
    check("Carbon columns have no nulls", sum(c_nulls.values()) == 0, str(c_nulls))

    print("\n--- 3. Uniqueness and continuity ---")
    check("Demand timestamps unique", demand.select("period_start_utc").distinct().count() == demand_rows)
    check("Carbon timestamps unique", carbon.select("period_start_utc").distinct().count() == carbon_rows)
    check_continuity(demand, "period_start_utc", "Demand")
    check_continuity(carbon, "period_start_utc", "Carbon")

    print("\n--- 4. Value ranges ---")
    min_nd = demand.agg(F.min("nd")).first()[0]
    min_ci, max_ci = carbon.agg(F.min("intensity_actual"), F.max("intensity_actual")).first()
    check("Demand (nd) is positive", min_nd > 0, f"min nd = {min_nd:,.0f} MW")
    check("Carbon intensity in plausible range (0-600)", 0 <= min_ci and max_ci <= 600, f"{min_ci} to {max_ci} gCO2/kWh")

    print("\n--- 5. Join coverage ---")
    unmatched = demand.join(carbon.select("period_start_utc"), "period_start_utc", "left_anti").count()
    check("Every demand row has a carbon match", unmatched == 0, f"{unmatched:,} unmatched")


if __name__ == "__main__":
    print("--- Starting Stage 4: PySpark Data Validation ---")
    started = datetime.now()
    spark = get_spark_session()
    try:
        validate(spark)
    finally:
        spark.stop()
    passed, total = sum(results), len(results)
    print(f"\n{passed}/{total} checks passed in {(datetime.now() - started).total_seconds():.2f} seconds")
    sys.exit(0 if passed == total else 1)