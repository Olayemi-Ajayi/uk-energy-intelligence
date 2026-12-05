# UK Energy Intelligence Pipeline

An end-to-end data engineering pipeline that combines UK half-hourly electricity demand (NESO) with grid carbon intensity (National Grid ESO Carbon Intensity API) to estimate daily electricity-related CO₂ emissions.

**Stack:** Python, pandas, PySpark, Parquet, REST APIs

## Architecture

```
NESO demand CSV ──► Stage 2: ingest ──► data/processed/neso_demand_processed.parquet ─┐
                                                                                        ├─► Stage 4: validate ─► Stage 5: transform ─► silver + gold
Carbon Intensity API ─► Stage 3: ingest ─► data/processed/carbon_intensity_processed.parquet ─┘
```

| Stage | Script | What it does |
|-------|--------|--------------|
| 2 | `ingestion/batch/ingest_neso_demand.py` | Downloads the 2026 demand CSV, standardises columns, validates settlement periods, saves Parquet |
| 3 | `ingestion/api/ingest_carbon_intensity.py` | Fetches half-hourly carbon intensity in 13-day chunks (API limit is 14 days), aligned to the demand date range |
| 4 | `validation/validate_datasets.py` | PySpark checks: nulls, duplicate timestamps, missing half-hours, value ranges, join coverage |
| 5 | `transformation/transform_energy.py` | Joins both datasets on a UTC timestamp; builds silver (half-hourly) and gold (daily) tables |

## Key design decisions

- **UTC timestamps from settlement periods.** NESO publishes `settlement_date` + `settlement_period` (1-48), not a timestamp. A settlement day starts at London midnight and has 46 or 50 periods on clock-change days. The pipeline treats London midnight as a UTC instant and adds `(period - 1) × 30` minutes, which stays correct on those days.
- **Chunked API calls** with retries, so a full-year range can be fetched without hitting the 14-day limit.
- **Validation before transformation:** the pipeline checks that the datasets are complete and join cleanly (0 unmatched rows) before building outputs.
- **Emissions estimate:** `National Demand (MW) × 0.5 h × intensity (gCO₂/kWh) / 1000 = tonnes CO₂` per half-hour. This uses national demand, which excludes embedded generation, so it is an estimate rather than an official figure.

## Results (1 Jan to 14 Nov 2026)

- 15,264 half-hourly records across 318 days, with 0 unmatched rows in the join
- Average national demand ~25.6 GW; average carbon intensity ~125 gCO₂/kWh
- Estimated emissions ~80,000 tCO₂ per day on average

## Run it

Requires Python 3.11+ and Java 17 (for PySpark).

```bash
pip install -r requirements.txt
python ingestion/batch/ingest_neso_demand.py
python ingestion/api/ingest_carbon_intensity.py
python validation/validate_datasets.py
python transformation/transform_energy.py
```

Outputs are written to `data/` (not committed).

## Data sources

- NESO Data Portal: Historic Demand Data
- Carbon Intensity API (carbonintensity.org.uk)
