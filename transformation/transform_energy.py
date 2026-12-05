"""Stage 5: PySpark transformation (silver + gold layers).

Location: transformation/transform_energy.py

silver: half-hourly demand joined to carbon intensity on a UTC timestamp
gold:   daily summary (demand, average intensity, estimated emissions)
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
SILVER_PARQUET = PROJECT_ROOT / "data" / "silver" / "energy_half_hourly.parquet"
GOLD_PARQUET = PROJECT_ROOT / "data" / "gold" / "energy_daily_summary.parquet"

HALF_HOUR_SECONDS = 1800
# Kept from the demand file if present
DEMAND_KEEP = ["nd", "tsd", "embedded_wind_generation", "embedded_solar_generation"]


def get_spark_session(app_name: str = "UKEnergyTransform") -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def prepare_demand(spark: SparkSession) -> DataFrame:
    """Build a UTC timestamp from settlement_date + settlement_period.

    A settlement day starts at local (Europe/London) midnight. Treat that as a UTC
    instant, then add (period - 1) * 30 minutes: correct on 46/50-period days too.
    """
    df = spark.read.parquet(DEMAND_PARQUET.as_uri())
    keep = [c for c in DEMAND_KEEP if c in df.columns]

    local_midnight_utc = F.to_utc_timestamp(
        F.col("settlement_date").cast("date").cast("timestamp"), "Europe/London"
    )
    return (
        df.withColumn(
            "period_start_utc",
            (local_midnight_utc.cast("long") + (F.col("settlement_period") - 1) * HALF_HOUR_SECONDS).cast("timestamp"),
        )
        .select(
            "period_start_utc",
            F.col("settlement_date").cast("date").alias("settlement_date"),
            F.col("settlement_period").cast("int").alias("settlement_period"),
            *[F.col(c).cast("double") for c in keep],
        )
        .dropDuplicates(["period_start_utc"])
    )


def prepare_carbon(spark: SparkSession) -> DataFrame:
    df = spark.read.parquet(CARBON_PARQUET.as_uri())
    return (
        df.select(
            F.col("from_time").cast("timestamp").alias("period_start_utc"),
            F.col("intensity_actual").cast("double"),
            F.col("intensity_forecast").cast("double"),
            "intensity_index",
        )
        .withColumn("intensity_best", F.coalesce("intensity_actual", "intensity_forecast"))
        .dropDuplicates(["period_start_utc"])
    )


def build_silver(demand: DataFrame, carbon: DataFrame) -> DataFrame:
    joined = demand.join(carbon, on="period_start_utc", how="inner")
    # nd is MW over 30 minutes -> MWh = MW * 0.5
    # MWh * (gCO2/kWh) / 1000 = tonnes CO2
    return (
        joined.withColumn("nd_mwh", F.col("nd") * 0.5)
        .withColumn("est_emissions_tco2", F.col("nd_mwh") * F.col("intensity_best") / 1000)
    )


def build_gold(silver: DataFrame) -> DataFrame:
    return (
        silver.groupBy("settlement_date")
        .agg(
            F.count("*").alias("periods"),
            F.round(F.avg("nd"), 1).alias("avg_demand_mw"),
            F.max("nd").alias("peak_demand_mw"),
            F.round(F.sum("nd_mwh"), 1).alias("total_demand_mwh"),
            F.round(F.avg("intensity_best"), 1).alias("avg_intensity_gco2_kwh"),
            F.round(F.sum("est_emissions_tco2"), 1).alias("est_emissions_tco2"),
        )
        .orderBy("settlement_date")
    )


def save(df: DataFrame, path: Path) -> None:
    """Write via pandas: avoids the Hadoop/winutils requirement on Windows.
    Fine here because silver/gold are small (tens of thousands of rows)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    df.toPandas().to_parquet(path, index=False, engine="pyarrow")
    print(f"Saved: {path}")


def main(spark: SparkSession) -> None:
    demand = prepare_demand(spark)
    carbon = prepare_carbon(spark)
    print(f"Demand rows: {demand.count():,} | Carbon rows: {carbon.count():,}")

    silver = build_silver(demand, carbon).cache()
    print(f"Silver (joined) rows: {silver.count():,}")
    silver.orderBy("period_start_utc").show(5, truncate=False)

    gold = build_gold(silver)
    gold.show(10, truncate=False)

    save(silver.orderBy("period_start_utc"), SILVER_PARQUET)
    save(gold, GOLD_PARQUET)


if __name__ == "__main__":
    print("--- Starting Stage 5: PySpark Transformation ---")
    started = datetime.now()
    spark = get_spark_session()
    try:
        main(spark)
    finally:
        spark.stop()
    print(f"--- Completed in {(datetime.now() - started).total_seconds():.2f} seconds ---")